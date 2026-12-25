//! Unit tests for the parts where silent bugs would hurt most:
//! key normalisation, invalidation, the read/write race, and learning.

use std::time::Duration;

use bson::{doc, Document};

use crate::{
    cache::{Cache, CacheConfig},
    command::{self, Class, Scope},
    policy::{Features, Policy, SKIP},
    wire,
};

fn test_config() -> CacheConfig {
    CacheConfig {
        enabled: true,
        max_bytes: 8 * 1024 * 1024,
        max_entry_bytes: 1024 * 1024,
        max_ttl: Duration::from_secs(300),
        excluded_dbs: vec!["admin".into(), "local".into(), "config".into()],
        mem_cost_ms_per_kb_sec: 0.002,
        policy_file: None,
    }
}

/// Build an OP_MSG with a single kind-0 body section.
fn op_msg(request_id: i32, response_to: i32, flags: u32, body: &Document) -> Vec<u8> {
    let mut doc_bytes = Vec::new();
    body.to_writer(&mut doc_bytes).unwrap();

    let len = 16 + 4 + 1 + doc_bytes.len();
    let mut m = Vec::with_capacity(len);
    m.extend_from_slice(&(len as i32).to_le_bytes());
    m.extend_from_slice(&request_id.to_le_bytes());
    m.extend_from_slice(&response_to.to_le_bytes());
    m.extend_from_slice(&wire::OP_MSG.to_le_bytes());
    m.extend_from_slice(&flags.to_le_bytes());
    m.push(0);
    m.extend_from_slice(&doc_bytes);
    m
}

fn read_key(msg: &[u8]) -> Option<(u128, String)> {
    match command::classify(msg, &test_config()) {
        Class::Read { key, ns } => Some((key, ns)),
        _ => None,
    }
}

#[test]
fn same_query_different_session_has_same_key() {
    let a = op_msg(1, 0, 0, &doc! { "find": "users", "filter": { "age": 30 }, "$db": "app",
        "lsid": { "id": 1 }, "$clusterTime": { "t": 1 } });
    let b = op_msg(9, 0, 0, &doc! { "find": "users", "filter": { "age": 30 }, "$db": "app",
        "lsid": { "id": 2 }, "$clusterTime": { "t": 99 } });
    let c = op_msg(2, 0, 0, &doc! { "find": "users", "filter": { "age": 31 }, "$db": "app" });
    let (ka, ns) = read_key(&a).unwrap();
    let (kb, _) = read_key(&b).unwrap();
    let (kc, _) = read_key(&c).unwrap();
    assert_eq!(ns, "app.users");
    assert_eq!(ka, kb);
    assert_ne!(ka, kc);
}

#[test]
fn classification() {
    let cfg = test_config();
    let kind = |d: Document| command::classify(&op_msg(1, 0, 0, &d), &cfg);

    assert!(matches!(kind(doc! { "insert": "users", "$db": "app" }),
        Class::Write { scope: Scope::Ns(ref n), expects_reply: true } if n == "app.users"));
    assert!(matches!(kind(doc! { "hello": 1, "$db": "admin" }), Class::Passthrough));
    assert!(matches!(kind(doc! { "getMore": 5_i64, "collection": "users", "$db": "app" }), Class::Passthrough));
    assert!(matches!(kind(doc! { "commitTransaction": 1, "$db": "admin" }),
        Class::Write { scope: Scope::All, .. }));
    assert!(matches!(kind(doc! { "someFutureCommand": 1, "$db": "app" }),
        Class::Write { scope: Scope::All, .. }));
    // Excluded db, transactions and tailable cursors are never cached.
    assert!(matches!(kind(doc! { "find": "x", "$db": "local" }), Class::Passthrough));
    assert!(matches!(kind(doc! { "find": "x", "$db": "app", "txnNumber": 1_i64 }), Class::Passthrough));
    assert!(matches!(kind(doc! { "find": "x", "$db": "app", "tailable": true }), Class::Passthrough));
    // Read-only aggregate passes; $out aggregate invalidates.
    assert!(matches!(kind(doc! { "aggregate": "x", "$db": "app", "pipeline": [ { "$match": {} } ] }),
        Class::Passthrough));
    assert!(matches!(kind(doc! { "aggregate": "x", "$db": "app", "pipeline": [ { "$out": "y" } ] }),
        Class::Write { scope: Scope::All, .. }));
    // Unacknowledged write (moreToCome) expects no reply.
    let unack = op_msg(1, 0, wire::FLAG_MORE_TO_COME, &doc! { "insert": "users", "$db": "app" });
    assert!(matches!(command::classify(&unack, &cfg), Class::Write { expects_reply: false, .. }));
}

#[test]
fn only_complete_ok_replies_are_cacheable() {
    let good = op_msg(1, 7, 0, &doc! { "cursor": { "id": 0_i64, "ns": "a.b", "firstBatch": [] }, "ok": 1.0 });
    let open_cursor = op_msg(1, 7, 0, &doc! { "cursor": { "id": 55_i64, "ns": "a.b", "firstBatch": [] }, "ok": 1.0 });
    let failed = op_msg(1, 7, 0, &doc! { "ok": 0.0, "errmsg": "nope" });
    let count = op_msg(1, 7, 0, &doc! { "n": 3, "ok": 1.0 });
    assert!(command::response_is_cacheable(&good));
    assert!(command::response_is_cacheable(&count));
    assert!(!command::response_is_cacheable(&open_cursor));
    assert!(!command::response_is_cacheable(&failed));
}

#[test]
fn cache_hit_then_write_invalidates() {
    let cache = Cache::new(test_config());
    let reply = op_msg(1, 7, 0, &doc! { "cursor": { "id": 0_i64, "firstBatch": [] }, "ok": 1.0 });

    // The policy explores randomly at first; try several distinct keys until one is stored.
    let mut stored = None;
    for k in 1..200u128 {
        let t = cache.begin("app.users");
        cache.complete(k, "app.users", t, &reply);
        if cache.lookup(k, "app.users").is_some() {
            stored = Some(k);
            break;
        }
    }
    let key = stored.expect("policy never chose to cache anything");

    let mut served = cache.lookup(key, "app.users").unwrap().as_ref().clone();
    wire::set_response_to(&mut served, 1234);
    assert_eq!(wire::response_to(&served), 1234);

    cache.write_forwarded(&Scope::Ns("app.users".into()));
    assert!(cache.lookup(key, "app.users").is_none(), "write must drop cached reads");
}

#[test]
fn read_racing_a_write_is_never_stored() {
    let cache = Cache::new(test_config());
    let reply = op_msg(1, 7, 0, &doc! { "cursor": { "id": 0_i64, "firstBatch": [] }, "ok": 1.0 });

    for k in 1..300u128 {
        let ticket = cache.begin("app.users"); // read forwarded
        cache.write_forwarded(&Scope::Ns("app.users".into())); // write lands meanwhile
        cache.complete(k, "app.users", ticket, &reply); // read reply arrives late
        assert!(cache.lookup(k, "app.users").is_none(), "stale read was cached");
    }
}

#[test]
fn policy_learns_from_rewards() {
    let mut p = Policy::new(Duration::from_secs(300));
    let state = Features { frequency: 1, write_rate: 5.0, latency_ms: 1.0, size_bytes: 500_000 }.encode();

    // Heavy-write, large, cheap query: every cached copy dies unused (negative reward).
    for _ in 0..200 {
        for a in 1..4 {
            p.update(state, a, -50.0);
        }
        p.update(state, SKIP, 0.0);
    }
    assert_eq!(p.greedy(state), SKIP);

    // Hot, slow, small, rarely-written query: caching pays off.
    let hot = Features { frequency: 12, write_rate: 0.0, latency_ms: 80.0, size_bytes: 2_000 }.encode();
    for _ in 0..200 {
        p.update(hot, 3, 800.0);
        p.update(hot, SKIP, -800.0);
    }
    assert_eq!(p.greedy(hot), 3);
}

// ---------------------------------------------------------------------------
// End-to-end: real relay loop, in-memory sockets, fake MongoDB on the far side.
// ---------------------------------------------------------------------------

use std::sync::{
    atomic::{AtomicUsize, Ordering},
    Arc,
};

use tokio::io::{duplex, AsyncWriteExt, BufReader};

async fn roundtrip<R, W>(r: &mut BufReader<R>, w: &mut W, id: i32, body: &Document) -> Vec<u8>
where
    R: tokio::io::AsyncRead + Unpin,
    W: tokio::io::AsyncWrite + Unpin,
{
    w.write_all(&op_msg(id, 0, 0, body)).await.unwrap();
    w.flush().await.unwrap();
    let reply = wire::read_message(r).await.unwrap().expect("connection closed");
    assert_eq!(wire::response_to(&reply), id, "reply must be addressed to the request");
    reply
}

#[tokio::test]
async fn relay_serves_hits_and_invalidates_on_write() {
    let proxy = crate::Proxy::new("localhost".into(), 27017, Cache::new(test_config()));

    let (client_side, proxy_client) = duplex(1 << 20);
    let (proxy_upstream, server_side) = duplex(1 << 20);

    // Fake MongoDB: answers every message, counting what actually reaches it.
    let reached_server = Arc::new(AtomicUsize::new(0));
    let counter = Arc::clone(&reached_server);
    tokio::spawn(async move {
        let (r, mut w) = tokio::io::split(server_side);
        let mut r = BufReader::new(r);
        while let Ok(Some(msg)) = wire::read_message(&mut r).await {
            counter.fetch_add(1, Ordering::SeqCst);
            let reply_body = if wire::parse_op_msg(&msg)
                .and_then(|m| m.body.get_str("find").ok().map(|_| ()))
                .is_some()
            {
                doc! { "cursor": { "id": 0_i64, "ns": "app.users", "firstBatch": [ { "n": 1 } ] }, "ok": 1.0 }
            } else {
                doc! { "n": 1, "ok": 1.0 }
            };
            let reply = op_msg(777, wire::request_id(&msg), 0, &reply_body);
            if w.write_all(&reply).await.is_err() {
                break;
            }
        }
    });

    tokio::spawn(async move {
        let _ = proxy.relay(proxy_client, proxy_upstream).await;
    });

    let (cr, mut cw) = tokio::io::split(client_side);
    let mut cr = BufReader::new(cr);
    let find = doc! { "find": "users", "filter": { "active": true }, "$db": "app" };

    // 1. Repeat the same query many times; the cache must absorb some of them.
    let total = 60;
    for i in 0..total {
        let reply = roundtrip(&mut cr, &mut cw, 100 + i, &find).await;
        assert!(command::response_is_cacheable(&reply));
    }
    let after_reads = reached_server.load(Ordering::SeqCst);
    assert!(after_reads >= 1);
    assert!(after_reads < total as usize, "no request was ever served from cache ({after_reads}/{total})");

    // 2. A write goes through and must drop everything cached for the collection.
    roundtrip(&mut cr, &mut cw, 500, &doc! { "insert": "users", "documents": [ { "a": 1 } ], "$db": "app" }).await;
    assert_eq!(reached_server.load(Ordering::SeqCst), after_reads + 1);

    // 3. The next read must hit the server again (fresh data), not the cache.
    roundtrip(&mut cr, &mut cw, 501, &find).await;
    assert_eq!(reached_server.load(Ordering::SeqCst), after_reads + 2, "stale read served after a write");
}
