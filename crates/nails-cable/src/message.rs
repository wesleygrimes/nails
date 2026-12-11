//! Database operations on `solid_cable_messages` (`SolidCable::Message`).

use std::time::Duration;

use jiff::SignedDuration;
use nails::db::{Config as DbConfig, Dialect, ToValue, Value};
use nails::error::{Error, Result};
use sha2::{Digest, Sha256};

use crate::encryption::PayloadEncryptor;
use crate::schema::{ensure_table, with_cable_connection};

/// Maximum rows per single multi-row `INSERT` (4 params/row * 200 = 800, safely
/// below SQLite's bind parameter limit).
const INSERT_CHUNK_SIZE: usize = 200;

/// Maximum `channel_hash` values per `IN (?, ...)` query chunk so large
/// subscription sets never hit SQLite/PostgreSQL bind parameter limits.
pub(crate) const SELECT_HASH_CHUNK_SIZE: usize = 500;

/// Per-row outcome returned by [`broadcastable_tolerant`] so one undecryptable
/// row never stalls delivery for other channels.
pub(crate) enum BroadcastRow {
    Message(SolidMessage),
    DecodeError { id: i64, error: Error },
}

/// One persisted row from `solid_cable_messages`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct SolidMessage {
    pub id: i64,
    pub channel: String,
    pub payload: String,
    pub channel_hash: i64,
}

/// Computes `SolidCable::Message.channel_hash_for(channel)`:
/// `Digest::SHA256.digest(channel.to_s).unpack1("q>")` (first 8 bytes of SHA-256
/// unpacked as a big-endian signed 64-bit integer).
pub fn channel_hash_for(channel: &str) -> i64 {
    let digest = Sha256::digest(channel.as_bytes());
    let bytes: [u8; 8] = digest[..8].try_into().expect("SHA-256 digest is 32 bytes");
    i64::from_be_bytes(bytes)
}

/// Inserts a single message (`SolidCable::Message.broadcast`).
pub fn broadcast(db: Option<&DbConfig>, channel: &str, payload: &str, encryptor: Option<&PayloadEncryptor>) -> Result<()> {
    ensure_table(db)?;
    let created_at = nails::now();
    let hash = channel_hash_for(channel);
    let stored_payload = encode_payload(payload, encryptor);
    with_cable_connection(db, |c| {
        c.execute(
            "INSERT INTO solid_cable_messages (channel, payload, created_at, channel_hash) VALUES (?, ?, ?, ?)",
            &[channel.as_bytes().to_value(), stored_payload.to_value(), created_at.to_value(), hash.to_value()],
        )?;
        Ok(())
    })
}

/// Inserts a batch of messages in a single multi-row `INSERT`
/// (`SolidCable::Message.broadcast_batch`).
pub fn broadcast_batch(db: Option<&DbConfig>, messages: &[(String, String)], encryptor: Option<&PayloadEncryptor>) -> Result<()> {
    if messages.is_empty() {
        return Ok(());
    }
    ensure_table(db)?;
    let created_at = nails::now();
    with_cable_connection(db, |c| {
        for chunk in messages.chunks(INSERT_CHUNK_SIZE) {
            let placeholders = vec!["(?, ?, ?, ?)"; chunk.len()].join(", ");
            let sql = format!("INSERT INTO solid_cable_messages (channel, payload, created_at, channel_hash) VALUES {placeholders}");
            let mut params: Vec<Value> = Vec::with_capacity(chunk.len() * 4);
            for (channel, payload) in chunk {
                params.push(channel.as_bytes().to_value());
                params.push(encode_payload(payload, encryptor).to_value());
                params.push(created_at.to_value());
                params.push(channel_hash_for(channel).to_value());
            }
            c.execute(&sql, &params)?;
        }
        Ok(())
    })
}

/// Queries new messages for `channel_hashes` strictly after `last_id`, ordered by `id ASC`
/// (`SolidCable::Message.broadcastable`). Chunks large hash sets to stay under
/// SQLite/PostgreSQL bind limits.
pub fn broadcastable(db: Option<&DbConfig>, channel_hashes: &[i64], last_id: i64, encryptor: Option<&PayloadEncryptor>) -> Result<Vec<SolidMessage>> {
    let rows = broadcastable_tolerant(db, channel_hashes, last_id, encryptor)?;
    let mut out = Vec::with_capacity(rows.len());
    for row in rows {
        match row {
            BroadcastRow::Message(msg) => out.push(msg),
            BroadcastRow::DecodeError { error, .. } => return Err(error),
        }
    }
    Ok(out)
}

/// Like [`broadcastable`], returning per-row decode errors instead of aborting
/// the whole batch so the polling listener can log and advance `last_id` past an
/// undecryptable row.
pub(crate) fn broadcastable_tolerant(
    db: Option<&DbConfig>,
    channel_hashes: &[i64],
    last_id: i64,
    encryptor: Option<&PayloadEncryptor>,
) -> Result<Vec<BroadcastRow>> {
    if channel_hashes.is_empty() {
        return Ok(Vec::new());
    }
    ensure_table(db)?;
    with_cable_connection(db, |c| {
        let mut out = Vec::new();
        for chunk in channel_hashes.chunks(SELECT_HASH_CHUNK_SIZE) {
            let marks = vec!["?"; chunk.len()].join(", ");
            let sql = format!("SELECT id, channel, payload, channel_hash FROM solid_cable_messages WHERE channel_hash IN ({marks}) AND id > ? ORDER BY id ASC");
            let mut params: Vec<Value> = Vec::with_capacity(chunk.len() + 1);
            for h in chunk {
                params.push(h.to_value());
            }
            params.push(last_id.to_value());

            let rows = c.query(&sql, &params)?;
            for row in rows {
                let id: i64 = row.get("id")?;
                let channel_bytes: Vec<u8> = row.get("channel")?;
                let payload_bytes: Vec<u8> = row.get("payload")?;
                let channel_hash: i64 = row.get("channel_hash")?;
                match decode_payload(&payload_bytes, encryptor) {
                    Ok(decoded_payload) => out.push(BroadcastRow::Message(SolidMessage {
                        id,
                        channel: String::from_utf8_lossy(&channel_bytes).into_owned(),
                        payload: String::from_utf8_lossy(&decoded_payload).into_owned(),
                        channel_hash,
                    })),
                    Err(error) => out.push(BroadcastRow::DecodeError { id, error }),
                }
            }
        }
        if channel_hashes.len() > SELECT_HASH_CHUNK_SIZE {
            out.sort_by_key(|row| match row {
                BroadcastRow::Message(m) => m.id,
                BroadcastRow::DecodeError { id, .. } => *id,
            });
        }
        Ok(out)
    })
}

/// Returns `MAX(id)` or `0` when the table is empty (`SolidCable::Message.maximum(:id) || 0`).
pub fn last_message_id(db: Option<&DbConfig>) -> Result<i64> {
    ensure_table(db)?;
    with_cable_connection(db, |c| c.query_row("SELECT COALESCE(MAX(id), 0) FROM solid_cable_messages", &[]))
}

/// Total message rows currently stored in `solid_cable_messages`.
pub fn count(db: Option<&DbConfig>) -> Result<i64> {
    ensure_table(db)?;
    with_cable_connection(db, |c| c.query_row("SELECT COUNT(*) FROM solid_cable_messages", &[]))
}

/// Deletes up to `batch_size` rows older than `nails::now() - retention` inside
/// a transaction, using `FOR UPDATE SKIP LOCKED` (or `FOR UPDATE`) on Postgres
/// when `use_skip_locked` is configured (`SolidCable::TrimJob#perform`).
pub fn trim(db: Option<&DbConfig>, retention: Duration, batch_size: usize, use_skip_locked: bool) -> Result<usize> {
    ensure_table(db)?;
    let delta = SignedDuration::try_from(retention).unwrap_or_else(|_| SignedDuration::from_hours(24));
    let cutoff = nails::now() - delta;
    let limit = (batch_size.max(1)) as i64;

    with_cable_connection(db, |c| {
        c.begin()?;
        let res = (|| -> Result<usize> {
            let lock_clause = match (c.dialect(), use_skip_locked) {
                (Dialect::Postgres, true) => " FOR UPDATE SKIP LOCKED",
                (Dialect::Postgres, false) => " FOR UPDATE",
                (Dialect::Sqlite, _) => "",
            };
            let select_sql = format!("SELECT id FROM solid_cable_messages WHERE created_at < ? ORDER BY id ASC LIMIT ?{lock_clause}");
            let rows = c.query(&select_sql, &[cutoff.to_value(), limit.to_value()])?;
            if rows.is_empty() {
                return Ok(0);
            }
            let ids: Vec<i64> = rows.iter().map(|r| r.get_index(0)).collect::<Result<_>>()?;
            let marks = vec!["?"; ids.len()].join(", ");
            let delete_sql = format!("DELETE FROM solid_cable_messages WHERE id IN ({marks})");
            let params: Vec<Value> = ids.iter().map(ToValue::to_value).collect();
            c.execute(&delete_sql, &params)
        })();
        match res {
            Ok(deleted) => {
                c.commit()?;
                Ok(deleted)
            }
            Err(err) => {
                let _ = c.rollback();
                Err(err)
            }
        }
    })
}

fn encode_payload(payload: &str, encryptor: Option<&PayloadEncryptor>) -> Vec<u8> {
    match encryptor {
        Some(enc) => enc.encrypt(payload.as_bytes()),
        None => payload.as_bytes().to_vec(),
    }
}

fn decode_payload(raw: &[u8], encryptor: Option<&PayloadEncryptor>) -> Result<Vec<u8>> {
    match encryptor {
        Some(enc) => enc.decrypt(raw),
        None => Ok(raw.to_vec()),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn channel_hash_matches_ruby_sha256_big_endian_i64() {
        // Verified against: ruby -rdigest -e 'p Digest::SHA256.digest(s).unpack1("q>")'
        assert_eq!(channel_hash_for("chat"), 3_593_995_087_618_423_194);
        assert_eq!(channel_hash_for("room_1"), 2_954_631_055_270_604_662);
        assert_eq!(channel_hash_for("action_cable/user:1"), -2_684_171_565_520_201_017);
        assert_ne!(channel_hash_for("chat"), channel_hash_for("chat2"));
    }
}
