//! Decides what each client message *means* for the cache:
//!
//!   Read        a cacheable `find` / `count` / `distinct` -> look it up
//!   Write       something that may change data           -> invalidate
//!   Passthrough harmless (handshake, getMore, ping, ...)  -> just forward
//!
//! Anything we don't recognise is treated as a write that invalidates *everything*.
//! Being wrong in that direction only costs hit rate, never correctness.

use std::{
    collections::hash_map::DefaultHasher,
    hash::{Hash, Hasher},
};

use bson::{raw::RawBsonRef, Document, RawDocument};

use crate::{cache::CacheConfig, wire};

/// How much cached data a write invalidates.
#[derive(Clone, Debug)]
pub enum Scope {
    /// One collection, as `"db.collection"`.
    Ns(String),
    /// Everything.
    All,
}

pub enum Class {
    Passthrough,
    Read { key: u128, ns: String },
    Write { scope: Scope, expects_reply: bool },
}

/// Fields that differ between otherwise-identical queries and don't affect the result.
const KEY_IGNORED_FIELDS: &[&str] = &["lsid", "$clusterTime", "comment", "maxTimeMS", "signature"];

/// Commands that never change data and are never cached.
const NEUTRAL_COMMANDS: &[&str] = &[
    "hello",
    "ismaster",
    "ping",
    "saslstart",
    "saslcontinue",
    "authenticate",
    "logout",
    "endsessions",
    "startsession",
    "refreshsessions",
    "killsessions",
    "getmore",
    "killcursors",
    "buildinfo",
    "hostinfo",
    "listcollections",
    "listdatabases",
    "listindexes",
    "connectionstatus",
    "whatsmyuri",
    "getparameter",
    "getlasterror",
    "serverstatus",
    "dbstats",
    "collstats",
    "explain",
];

/// Commands that change exactly one collection, named by the command's first value.
const COLLECTION_WRITES: &[&str] = &[
    "insert",
    "update",
    "delete",
    "findandmodify",
    "drop",
    "createindexes",
    "dropindexes",
    "collmod",
    "create",
];

pub fn classify(msg: &[u8], cfg: &CacheConfig) -> Class {
    match wire::op_code(msg) {
        wire::OP_MSG => {}
        // Compressed messages could hide a write we can't read: invalidate to be safe.
        wire::OP_COMPRESSED => {
            return Class::Write {
                scope: Scope::All,
                expects_reply: false,
            }
        }
        // Legacy OP_QUERY / OP_REPLY: only used for the initial handshake on modern servers.
        _ => return Class::Passthrough,
    }

    let Some(parsed) = wire::parse_op_msg(msg) else {
        return conservative_write(false);
    };
    let expects_reply = parsed.flags & wire::FLAG_MORE_TO_COME == 0;

    let body = parsed.body;
    let Some(Ok((name, first_value))) = body.iter().next() else {
        return conservative_write(expects_reply);
    };

    let command = name.to_ascii_lowercase();
    let db = body.get_str("$db").unwrap_or("");
    let collection = first_value.as_str();

    match command.as_str() {
        "find" | "count" | "distinct" => {
            let Some(collection) = collection else {
                return Class::Passthrough;
            };
            // Plain requests only: no checksum, moreToCome or exhaustAllowed flags.
            if parsed.flags != 0 || cfg.is_excluded(db) || collection.starts_with("system.") {
                return Class::Passthrough;
            }
            match build_key(body) {
                Some(key) => Class::Read {
                    key,
                    ns: format!("{db}.{collection}"),
                },
                None => Class::Passthrough,
            }
        }
        c if COLLECTION_WRITES.contains(&c) => match collection {
            Some(coll) => Class::Write {
                scope: Scope::Ns(format!("{db}.{coll}")),
                expects_reply,
            },
            None => conservative_write(expects_reply),
        },
        "aggregate" => {
            if pipeline_writes(body) {
                conservative_write(expects_reply)
            } else {
                Class::Passthrough
            }
        }
        c if NEUTRAL_COMMANDS.contains(&c) => Class::Passthrough,
        // commitTransaction, renameCollection, dropDatabase, bulkWrite, anything new...
        _ => conservative_write(expects_reply),
    }
}

fn conservative_write(expects_reply: bool) -> Class {
    Class::Write {
        scope: Scope::All,
        expects_reply,
    }
}

/// True if an aggregate ends in `$out` / `$merge` (i.e. it writes).
fn pipeline_writes(body: &RawDocument) -> bool {
    let Ok(Some(RawBsonRef::Array(pipeline))) = body.get("pipeline") else {
        return false;
    };
    for stage in pipeline.into_iter().flatten() {
        if let RawBsonRef::Document(stage) = stage {
            if let Some(Ok((stage_name, _))) = stage.iter().next() {
                if stage_name == "$out" || stage_name == "$merge" {
                    return true;
                }
            }
        }
    }
    false
}

/// Normalise a read command and hash it to a 128-bit cache key.
/// Returns `None` if the command must never be cached (transactions, tailable cursors, ...).
fn build_key(body: &RawDocument) -> Option<u128> {
    let doc = Document::try_from(body).ok()?;

    if doc.contains_key("txnNumber") || doc.contains_key("autocommit") {
        return None;
    }
    if doc.get_bool("tailable").unwrap_or(false) || doc.get_bool("awaitData").unwrap_or(false) {
        return None;
    }
    if let Ok(rc) = doc.get_document("readConcern") {
        if matches!(rc.get_str("level"), Ok("linearizable") | Ok("snapshot")) {
            return None;
        }
    }

    let normalised: Document = doc
        .into_iter()
        .filter(|(k, _)| !KEY_IGNORED_FIELDS.contains(&k.as_str()))
        .collect();

    let mut bytes = Vec::with_capacity(128);
    normalised.to_writer(&mut bytes).ok()?;
    Some(hash128(&bytes))
}

fn hash128(bytes: &[u8]) -> u128 {
    let mut a = DefaultHasher::new();
    bytes.hash(&mut a);
    let mut b = DefaultHasher::new();
    0x9e37_79b9_7f4a_7c15u64.hash(&mut b);
    bytes.hash(&mut b);
    ((a.finish() as u128) << 64) | b.finish() as u128
}

/// Only cache clean, complete replies: `ok: 1`, no more messages coming, and any cursor
/// must be exhausted (id 0) so the whole result is inside this one message.
pub fn response_is_cacheable(resp: &[u8]) -> bool {
    let Some(parsed) = wire::parse_op_msg(resp) else {
        return false;
    };
    if parsed.flags & wire::FLAG_MORE_TO_COME != 0 {
        return false;
    }
    let body = parsed.body;

    let ok = match body.get("ok") {
        Ok(Some(RawBsonRef::Double(d))) => d == 1.0,
        Ok(Some(RawBsonRef::Int32(i))) => i == 1,
        Ok(Some(RawBsonRef::Int64(i))) => i == 1,
        _ => false,
    };
    if !ok {
        return false;
    }

    match body.get("cursor") {
        Ok(None) => true,
        Ok(Some(RawBsonRef::Document(cursor))) => {
            matches!(cursor.get("id"), Ok(Some(RawBsonRef::Int64(0))))
        }
        _ => false,
    }
}
