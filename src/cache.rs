//! The cache store, its consistency rules, and the reward signals that train the policy.
//!
//! Consistency (correctness) is handled with plain invalidation + epochs and does NOT
//! depend on the learned policy:
//!
//!   * A write forwarded through the proxy immediately drops the affected entries.
//!   * Each collection has an epoch counter, bumped when a write is forwarded and again
//!     when its reply arrives. A read only gets stored if the epoch is unchanged since the
//!     read was forwarded, so a read that raced a write can never be cached stale.
//!   * Writes that bypass the proxy are bounded only by the TTL (CACHE_MAX_TTL_SECS).
//!
//! The learned policy only decides *what is worth caching and for how long*.
//!
//! Reward signals (what the agent learns from):
//!
//!   CACHE action, paid when the entry dies (expired / invalidated / evicted):
//!       reward = hits * latency_saved_ms  -  mem_cost * size_kb * lifetime_secs
//!   SKIP action, via a "ghost" record kept for the longest TTL:
//!       reward = -(repeats * latency_ms)      (the hits we would have gotten)
//!
//! So the agent compares "latency I'd save" against "memory I'd burn" for each situation.

use std::{
    collections::{HashMap, HashSet},
    env,
    path::PathBuf,
    sync::{Arc, Mutex, MutexGuard},
    time::{Duration, Instant},
};

use indexmap::IndexMap;
use tokio::task::JoinHandle;
use tracing::{info, warn};

use crate::{
    command::Scope,
    policy::{self, Features, Policy, SKIP},
};

/// Time constant of the per-collection write-rate estimate.
const WRITE_RATE_TAU_SECS: f64 = 10.0;
/// How long a query counts as "recently seen" for the frequency feature.
const SEEN_WINDOW: Duration = Duration::from_secs(60);
/// Upper bound on ghost records (metadata only).
const MAX_GHOSTS: usize = 200_000;
/// Random samples examined per eviction (Redis-style approximated eviction).
const EVICTION_SAMPLES: usize = 8;

#[derive(Clone, Debug)]
pub struct CacheConfig {
    pub enabled: bool,
    pub max_bytes: usize,
    pub max_entry_bytes: usize,
    pub max_ttl: Duration,
    pub excluded_dbs: Vec<String>,
    /// Cost of holding 1 KB in memory for 1 second, in "milliseconds of latency" units.
    pub mem_cost_ms_per_kb_sec: f64,
    pub policy_file: Option<PathBuf>,
}

impl CacheConfig {
    pub fn from_env() -> Self {
        fn var<T: std::str::FromStr>(name: &str, default: T) -> T {
            env::var(name)
                .ok()
                .and_then(|v| v.parse().ok())
                .unwrap_or(default)
        }

        let excluded = env::var("CACHE_EXCLUDE_DBS").unwrap_or_else(|_| "admin,local,config".into());
        let policy_file = env::var("CACHE_POLICY_FILE").unwrap_or_else(|_| "fasdb_policy.json".into());

        Self {
            enabled: var("CACHE_ENABLED", true),
            max_bytes: var::<usize>("CACHE_MAX_MB", 256) * 1024 * 1024,
            max_entry_bytes: var::<usize>("CACHE_MAX_ENTRY_KB", 1024) * 1024,
            max_ttl: Duration::from_secs(var("CACHE_MAX_TTL_SECS", 300)),
            excluded_dbs: excluded
                .split(',')
                .map(|s| s.trim().to_string())
                .filter(|s| !s.is_empty())
                .collect(),
            mem_cost_ms_per_kb_sec: var("CACHE_MEM_COST", 0.002),
            policy_file: if policy_file.is_empty() {
                None
            } else {
                Some(PathBuf::from(policy_file))
            },
        }
    }

    pub fn is_excluded(&self, db: &str) -> bool {
        self.excluded_dbs.iter().any(|d| d == db)
    }
}

/// Captured when a read is forwarded upstream; checked again when the reply arrives.
#[derive(Clone, Copy, Debug)]
pub struct Ticket {
    epoch: u64,
    started: Instant,
}

struct Entry {
    response: Arc<Vec<u8>>,
    ns: String,
    size: usize,
    created: Instant,
    expires: Instant,
    hits: u32,
    latency_ms: f64,
    state: usize,
    action: usize,
}

/// Remembers a query we chose NOT to cache, so we can tell if that was a mistake.
struct Ghost {
    epoch: u64,
    expires: Instant,
    repeats: u32,
    latency_ms: f64,
    state: usize,
    ns: String,
}

struct Seen {
    count: u32,
    last: Instant,
}

struct NsState {
    epoch: u64,
    write_rate: f64,
    updated: Instant,
}

#[derive(Default)]
struct Counters {
    lookups: u64,
    hits: u64,
    stores: u64,
    skips: u64,
    explored: u64,
    evictions: u64,
    invalidated: u64,
    expired: u64,
    stale_rejected: u64,
    too_large: u64,
    reward_sum: f64,
    reward_count: u64,
}

struct Inner {
    cfg: Arc<CacheConfig>,
    policy: Policy,
    entries: IndexMap<u128, Entry>,
    by_ns: HashMap<String, HashSet<u128>>,
    ghosts: HashMap<u128, Ghost>,
    seen: HashMap<u128, Seen>,
    ns_state: HashMap<String, NsState>,
    global_epoch: u64,
    global_rate: f64,
    global_updated: Instant,
    bytes: usize,
    counters: Counters,
    ticks: u64,
}

fn decay(rate: f64, since: Instant, now: Instant) -> f64 {
    rate * (-(now.saturating_duration_since(since).as_secs_f64()) / WRITE_RATE_TAU_SECS).exp()
}

impl Inner {
    fn ns_epoch(&self, ns: &str) -> u64 {
        self.global_epoch + self.ns_state.get(ns).map_or(0, |s| s.epoch)
    }

    fn write_rate(&self, ns: &str, now: Instant) -> f64 {
        let local = self
            .ns_state
            .get(ns)
            .map_or(0.0, |s| decay(s.write_rate, s.updated, now));
        local + decay(self.global_rate, self.global_updated, now)
    }

    // ---------------------------------------------------------------- learning

    fn learn(&mut self, state: usize, action: usize, reward: f64) {
        self.policy.update(state, action, reward);
        self.counters.reward_sum += reward;
        self.counters.reward_count += 1;
    }

    /// An entry's life is over: pay out its reward.
    fn finish_entry(&mut self, e: Entry, now: Instant) {
        let lifetime = now.saturating_duration_since(e.created).as_secs_f64();
        let size_kb = e.size as f64 / 1024.0;
        let reward = e.hits as f64 * e.latency_ms
            - self.cfg.mem_cost_ms_per_kb_sec * size_kb * lifetime;
        self.learn(e.state, e.action, reward);
    }

    /// A skipped query's counterfactual window is over: penalise it for hits we missed.
    fn finish_ghost(&mut self, g: Ghost) {
        let reward = -(g.repeats as f64) * g.latency_ms;
        self.learn(g.state, SKIP, reward);
    }

    // ---------------------------------------------------------------- removal

    fn remove_entry(&mut self, key: u128) -> Option<Entry> {
        let e = self.entries.swap_remove(&key)?;
        self.bytes -= e.size;
        if let Some(set) = self.by_ns.get_mut(&e.ns) {
            set.remove(&key);
            if set.is_empty() {
                self.by_ns.remove(&e.ns);
            }
        }
        Some(e)
    }

    fn invalidate_ns(&mut self, ns: &str, now: Instant) {
        let Some(keys) = self.by_ns.remove(ns) else {
            return;
        };
        for key in keys {
            if let Some(e) = self.entries.swap_remove(&key) {
                self.bytes -= e.size;
                self.counters.invalidated += 1;
                self.finish_entry(e, now);
            }
        }
    }

    fn invalidate_all(&mut self, now: Instant) {
        let entries = std::mem::take(&mut self.entries);
        self.by_ns.clear();
        self.bytes = 0;
        for (_, e) in entries {
            self.counters.invalidated += 1;
            self.finish_entry(e, now);
        }
    }

    fn evict_one(&mut self, now: Instant) -> bool {
        let len = self.entries.len();
        if len == 0 {
            return false;
        }

        // Sample a few entries and drop the one with the lowest value density.
        let mut victim: Option<(u128, f64, Instant)> = None;
        for _ in 0..EVICTION_SAMPLES.min(len) {
            let idx = fastrand::usize(..len);
            let Some((key, e)) = self.entries.get_index(idx) else {
                continue;
            };
            let size_kb = (e.size as f64 / 1024.0).max(1.0);
            let score = (e.hits as f64 + 1.0) * e.latency_ms.max(0.1) / size_kb;
            let better = match victim {
                None => true,
                Some((_, best, created)) => {
                    score < best || (score == best && e.created < created)
                }
            };
            if better {
                victim = Some((*key, score, e.created));
            }
        }

        match victim.and_then(|(key, _, _)| self.remove_entry(key)) {
            Some(e) => {
                self.counters.evictions += 1;
                self.finish_entry(e, now);
                true
            }
            None => false,
        }
    }

    // ---------------------------------------------------------------- operations

    fn lookup(&mut self, key: u128, ns: &str, now: Instant) -> Option<Arc<Vec<u8>>> {
        self.counters.lookups += 1;

        let seen = self.seen.entry(key).or_insert(Seen { count: 0, last: now });
        if now.saturating_duration_since(seen.last) > SEEN_WINDOW {
            seen.count = 0;
        }
        seen.count += 1;
        seen.last = now;

        if let Some(e) = self.entries.get_mut(&key) {
            if e.expires > now {
                e.hits += 1;
                self.counters.hits += 1;
                return Some(Arc::clone(&e.response));
            }
            // Expired but not yet swept.
            if let Some(e) = self.remove_entry(key) {
                self.counters.expired += 1;
                self.finish_entry(e, now);
            }
        }

        // A miss on a query we previously skipped: caching it would have been a hit.
        let epoch = self.ns_epoch(ns);
        if let Some(g) = self.ghosts.get_mut(&key) {
            if g.epoch == epoch && g.expires > now {
                g.repeats += 1;
            } else if let Some(g) = self.ghosts.remove(&key) {
                self.finish_ghost(g);
            }
        }
        None
    }

    fn begin(&self, ns: &str, now: Instant) -> Ticket {
        Ticket {
            epoch: self.ns_epoch(ns),
            started: now,
        }
    }

    fn complete(&mut self, key: u128, ns: &str, ticket: Ticket, resp: &[u8], now: Instant) {
        if resp.len() > self.cfg.max_entry_bytes {
            self.counters.too_large += 1;
            return;
        }
        if ticket.epoch != self.ns_epoch(ns) {
            // A write raced this read. The result may be stale: never store it.
            self.counters.stale_rejected += 1;
            return;
        }
        if self.entries.contains_key(&key) {
            return;
        }

        let features = Features {
            frequency: self.seen.get(&key).map_or(1, |s| s.count),
            write_rate: self.write_rate(ns, now),
            latency_ms: now.saturating_duration_since(ticket.started).as_secs_f64() * 1000.0,
            size_bytes: resp.len(),
        };
        let state = features.encode();

        // Settle any earlier "skip" decision for this key before deciding again.
        if let Some(g) = self.ghosts.remove(&key) {
            self.finish_ghost(g);
        }

        let (action, explored) = self.policy.choose(state);
        if explored {
            self.counters.explored += 1;
        }

        let Some(ttl) = self.policy.ttl_for(action) else {
            self.counters.skips += 1;
            if self.ghosts.len() < MAX_GHOSTS {
                self.ghosts.insert(
                    key,
                    Ghost {
                        epoch: ticket.epoch,
                        expires: now + self.cfg.max_ttl,
                        repeats: 0,
                        latency_ms: features.latency_ms,
                        state,
                        ns: ns.to_string(),
                    },
                );
            }
            return;
        };

        while self.bytes + resp.len() > self.cfg.max_bytes {
            if !self.evict_one(now) {
                return;
            }
        }

        self.bytes += resp.len();
        self.by_ns.entry(ns.to_string()).or_default().insert(key);
        self.entries.insert(
            key,
            Entry {
                response: Arc::new(resp.to_vec()),
                ns: ns.to_string(),
                size: resp.len(),
                created: now,
                expires: now + ttl,
                hits: 0,
                latency_ms: features.latency_ms,
                state,
                action,
            },
        );
        self.counters.stores += 1;
    }

    fn write_forwarded(&mut self, scope: &Scope, now: Instant) {
        match scope {
            Scope::Ns(ns) => {
                let st = self.ns_state.entry(ns.clone()).or_insert(NsState {
                    epoch: 0,
                    write_rate: 0.0,
                    updated: now,
                });
                st.write_rate = decay(st.write_rate, st.updated, now) + 1.0 / WRITE_RATE_TAU_SECS;
                st.updated = now;
                st.epoch += 1;
                self.invalidate_ns(ns, now);
            }
            Scope::All => {
                self.global_rate =
                    decay(self.global_rate, self.global_updated, now) + 1.0 / WRITE_RATE_TAU_SECS;
                self.global_updated = now;
                self.global_epoch += 1;
                self.invalidate_all(now);
            }
        }
    }

    /// The write's reply arrived: invalidate again and bump the epoch so any read that
    /// was in flight while the write was applied cannot be stored.
    fn write_completed(&mut self, scope: &Scope, now: Instant) {
        match scope {
            Scope::Ns(ns) => {
                if let Some(st) = self.ns_state.get_mut(ns) {
                    st.epoch += 1;
                }
                self.invalidate_ns(ns, now);
            }
            Scope::All => {
                self.global_epoch += 1;
                self.invalidate_all(now);
            }
        }
    }

    /// Once-a-second housekeeping.
    fn tick(&mut self, now: Instant) {
        self.ticks += 1;

        let expired: Vec<u128> = self
            .entries
            .iter()
            .filter(|(_, e)| e.expires <= now)
            .map(|(k, _)| *k)
            .collect();
        for key in expired {
            if let Some(e) = self.remove_entry(key) {
                self.counters.expired += 1;
                self.finish_entry(e, now);
            }
        }

        let dead: Vec<u128> = self
            .ghosts
            .iter()
            .filter(|(_, g)| g.expires <= now || g.epoch != self.ns_epoch(&g.ns))
            .map(|(k, _)| *k)
            .collect();
        for key in dead {
            if let Some(g) = self.ghosts.remove(&key) {
                self.finish_ghost(g);
            }
        }

        if self.ticks % 10 == 0 {
            self.seen
                .retain(|_, s| now.saturating_duration_since(s.last) <= SEEN_WINDOW);
            if self.seen.len() > 500_000 {
                self.seen.clear();
            }
        }
    }

    fn log_stats(&self) {
        let c = &self.counters;
        let hit_rate = if c.lookups == 0 {
            0.0
        } else {
            c.hits as f64 / c.lookups as f64 * 100.0
        };
        let avg_reward = if c.reward_count == 0 {
            0.0
        } else {
            c.reward_sum / c.reward_count as f64
        };
        let hist = self.policy.greedy_histogram();
        info!(
            hit_rate = format!("{hit_rate:.1}%"),
            lookups = c.lookups,
            hits = c.hits,
            entries = self.entries.len(),
            mb = format!("{:.1}", self.bytes as f64 / 1_048_576.0),
            stores = c.stores,
            skips = c.skips,
            explored = c.explored,
            evictions = c.evictions,
            invalidated = c.invalidated,
            expired = c.expired,
            stale_rejected = c.stale_rejected,
            too_large = c.too_large,
            epsilon = format!("{:.3}", self.policy.epsilon()),
            avg_reward = format!("{avg_reward:.3}"),
            learned_prefers_skip = hist[0],
            learned_prefers_ttl_short = hist[1],
            learned_prefers_ttl_mid = hist[2],
            learned_prefers_ttl_long = hist[3],
            "cache stats"
        );
    }
}

/// Cheap-to-clone handle around the shared cache state.
#[derive(Clone)]
pub struct Cache {
    inner: Arc<Mutex<Inner>>,
    cfg: Arc<CacheConfig>,
}

impl Cache {
    pub fn new(cfg: CacheConfig) -> Self {
        let cfg = Arc::new(cfg);
        let mut policy = Policy::new(cfg.max_ttl);

        if let Some(path) = &cfg.policy_file {
            match policy.load(path) {
                Ok(()) => info!(path = %path.display(), steps = policy.steps(), "Loaded learned policy"),
                Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
                    info!(path = %path.display(), "No saved policy yet; starting from scratch")
                }
                Err(e) => warn!(path = %path.display(), error = %e, "Could not load policy; starting fresh"),
            }
        }

        let now = Instant::now();
        let inner = Inner {
            cfg: Arc::clone(&cfg),
            policy,
            entries: IndexMap::new(),
            by_ns: HashMap::new(),
            ghosts: HashMap::new(),
            seen: HashMap::new(),
            ns_state: HashMap::new(),
            global_epoch: 0,
            global_rate: 0.0,
            global_updated: now,
            bytes: 0,
            counters: Counters::default(),
            ticks: 0,
        };

        Self {
            inner: Arc::new(Mutex::new(inner)),
            cfg,
        }
    }

    fn lock(&self) -> MutexGuard<'_, Inner> {
        self.inner.lock().unwrap_or_else(|e| e.into_inner())
    }

    pub fn config(&self) -> &CacheConfig {
        &self.cfg
    }

    pub fn enabled(&self) -> bool {
        self.cfg.enabled
    }

    pub fn lookup(&self, key: u128, ns: &str) -> Option<Arc<Vec<u8>>> {
        self.lock().lookup(key, ns, Instant::now())
    }

    pub fn begin(&self, ns: &str) -> Ticket {
        self.lock().begin(ns, Instant::now())
    }

    pub fn complete(&self, key: u128, ns: &str, ticket: Ticket, resp: &[u8]) {
        self.lock().complete(key, ns, ticket, resp, Instant::now());
    }

    pub fn write_forwarded(&self, scope: &Scope) {
        self.lock().write_forwarded(scope, Instant::now());
    }

    pub fn write_completed(&self, scope: &Scope) {
        self.lock().write_completed(scope, Instant::now());
    }

    /// For writes that never get a reply (unacknowledged / compressed): invalidate again
    /// a moment later, once the server has certainly applied them.
    pub fn write_completed_later(&self, scope: Scope) {
        let cache = self.clone();
        tokio::spawn(async move {
            tokio::time::sleep(Duration::from_secs(1)).await;
            cache.write_completed(&scope);
        });
    }

    /// Persist the learned policy to disk.
    pub fn save_policy(&self) {
        let Some(path) = &self.cfg.policy_file else {
            return;
        };
        let json = match self.lock().policy.to_json() {
            Ok(j) => j,
            Err(e) => {
                warn!(error = %e, "Could not serialise policy");
                return;
            }
        };
        if let Err(e) = policy::write_policy_file(path, &json) {
            warn!(path = %path.display(), error = %e, "Could not save policy");
        }
    }

    /// Start the background task: housekeeping every second, stats every 10 s,
    /// policy checkpoint every 60 s.
    pub fn spawn_background(&self) -> JoinHandle<()> {
        let cache = self.clone();
        tokio::spawn(async move {
            let mut interval = tokio::time::interval(Duration::from_secs(1));
            let mut n: u64 = 0;
            loop {
                interval.tick().await;
                n += 1;
                cache.lock().tick(Instant::now());
                if n % 10 == 0 {
                    cache.lock().log_stats();
                }
                if n % 60 == 0 {
                    cache.save_policy();
                }
            }
        })
    }
}
