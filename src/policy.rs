//! The reinforcement-learning brain.
//!
//! Every time the proxy sees a cacheable read response it must decide:
//!
//!   action 0  SKIP          don't cache it
//!   action 1  CACHE (short) cache it with a short TTL
//!   action 2  CACHE (mid)   ...
//!   action 3  CACHE (long)  ...
//!
//! This is a *contextual bandit* (a one-step MDP) solved with tabular Q-learning:
//!
//!   state   = discretised features of the query (see `Features`)
//!   action  = one of the four above
//!   reward  = observed later, when the entry's life ends (see cache.rs)
//!
//!   Q(s, a) <- Q(s, a) + alpha * (reward - Q(s, a))
//!
//! Exploration is epsilon-greedy with a decaying epsilon.
//! The learned table is saved to disk so the policy survives restarts.

use std::{fs, io, path::Path, time::Duration};

use serde::{Deserialize, Serialize};

pub const SKIP: usize = 0;
pub const NUM_ACTIONS: usize = 4;

const FREQ_BUCKETS: usize = 4;
const WRITE_BUCKETS: usize = 5;
const LATENCY_BUCKETS: usize = 4;
const SIZE_BUCKETS: usize = 4;
pub const NUM_STATES: usize = FREQ_BUCKETS * WRITE_BUCKETS * LATENCY_BUCKETS * SIZE_BUCKETS;

/// Raw observations about a response we might cache.
#[derive(Clone, Copy, Debug)]
pub struct Features {
    /// How many times this exact query was seen recently (including this one).
    pub frequency: u32,
    /// Recent writes/sec on the collection (exponentially decayed).
    pub write_rate: f64,
    /// How long the upstream took to answer, in milliseconds.
    pub latency_ms: f64,
    /// Size of the full response message in bytes.
    pub size_bytes: usize,
}

impl Features {
    /// Discretise into a single state index in `0..NUM_STATES`.
    pub fn encode(&self) -> usize {
        let f = match self.frequency {
            0..=1 => 0,
            2..=3 => 1,
            4..=9 => 2,
            _ => 3,
        };
        let w = if self.write_rate < 0.01 {
            0
        } else if self.write_rate < 0.1 {
            1
        } else if self.write_rate < 1.0 {
            2
        } else if self.write_rate < 10.0 {
            3
        } else {
            4
        };
        let l = if self.latency_ms < 2.0 {
            0
        } else if self.latency_ms < 10.0 {
            1
        } else if self.latency_ms < 50.0 {
            2
        } else {
            3
        };
        let s = if self.size_bytes < 4 * 1024 {
            0
        } else if self.size_bytes < 64 * 1024 {
            1
        } else if self.size_bytes < 1024 * 1024 {
            2
        } else {
            3
        };
        ((f * WRITE_BUCKETS + w) * LATENCY_BUCKETS + l) * SIZE_BUCKETS + s
    }
}

#[derive(Serialize, Deserialize)]
struct Snapshot {
    q: Vec<[f64; NUM_ACTIONS]>,
    n: Vec<[u32; NUM_ACTIONS]>,
    steps: u64,
}

pub struct Policy {
    q: Vec<[f64; NUM_ACTIONS]>,
    n: Vec<[u32; NUM_ACTIONS]>,
    steps: u64,
    ttls: [Duration; 3],
}

impl Policy {
    pub fn new(max_ttl: Duration) -> Self {
        let max = max_ttl.as_secs_f64().max(3.0);
        let ttls = [
            Duration::from_secs_f64((max / 100.0).max(1.0)),
            Duration::from_secs_f64((max / 10.0).max(2.0)),
            Duration::from_secs_f64(max),
        ];
        Self {
            // Mild optimism for the caching actions so every arm gets tried early.
            q: vec![[0.0, 0.5, 0.5, 0.5]; NUM_STATES],
            n: vec![[0; NUM_ACTIONS]; NUM_STATES],
            steps: 0,
            ttls,
        }
    }

    /// Exploration rate: starts at 30%, decays towards a 5% floor.
    pub fn epsilon(&self) -> f64 {
        (0.30 / (1.0 + self.steps as f64 / 2000.0)).max(0.05)
    }

    pub fn steps(&self) -> u64 {
        self.steps
    }

    /// Epsilon-greedy action selection. Returns `(action, was_exploration)`.
    pub fn choose(&mut self, state: usize) -> (usize, bool) {
        self.steps += 1;
        if fastrand::f64() < self.epsilon() {
            (fastrand::usize(..NUM_ACTIONS), true)
        } else {
            (self.greedy(state), false)
        }
    }

    pub fn greedy(&self, state: usize) -> usize {
        let row = &self.q[state];
        let mut best = 0;
        for a in 1..NUM_ACTIONS {
            if row[a] > row[best] {
                best = a;
            }
        }
        best
    }

    pub fn ttl_for(&self, action: usize) -> Option<Duration> {
        if action == SKIP {
            None
        } else {
            Some(self.ttls[action - 1])
        }
    }

    /// Learn from an observed reward.
    pub fn update(&mut self, state: usize, action: usize, reward: f64) {
        let reward = reward.clamp(-500.0, 500.0);
        let n = &mut self.n[state][action];
        *n = n.saturating_add(1);
        let alpha = (1.0 / (*n as f64 + 1.0)).max(0.05);
        let q = &mut self.q[state][action];
        *q += alpha * (reward - *q);
    }

    /// For each action, how many *visited* states currently prefer it.
    pub fn greedy_histogram(&self) -> [usize; NUM_ACTIONS] {
        let mut hist = [0; NUM_ACTIONS];
        for s in 0..NUM_STATES {
            if self.n[s].iter().any(|&c| c > 0) {
                hist[self.greedy(s)] += 1;
            }
        }
        hist
    }

    pub fn to_json(&self) -> serde_json::Result<String> {
        serde_json::to_string(&Snapshot {
            q: self.q.clone(),
            n: self.n.clone(),
            steps: self.steps,
        })
    }

    pub fn load(&mut self, path: &Path) -> io::Result<()> {
        let text = fs::read_to_string(path)?;
        let snap: Snapshot = serde_json::from_str(&text)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        if snap.q.len() != NUM_STATES || snap.n.len() != NUM_STATES {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "policy file has a different state space; ignoring it",
            ));
        }
        self.q = snap.q;
        self.n = snap.n;
        self.steps = snap.steps;
        Ok(())
    }
}

/// Atomically write a serialised policy (write to a temp file, then rename).
pub fn write_policy_file(path: &Path, json: &str) -> io::Result<()> {
    let tmp = path.with_extension("tmp");
    fs::write(&tmp, json)?;
    fs::rename(&tmp, path)
}
