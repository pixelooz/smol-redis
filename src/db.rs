use std::collections::{BTreeSet, HashMap};
use std::mem;
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use anyhow::Context;
use bytes::Bytes;
use tokio::sync::{Notify, broadcast};
use tokio::time::Instant;

use crate::bail_other;
use crate::frame::Error;

/// Bounded per-channel capacity for Pub/Sub broadcasts.
/// Slow subscribers that fall behind by more than this many messages observe
/// `broadcast::error::RecvError::Lagged(skipped)`.
pub const PUBSUB_CHANNEL_CAPACITY: usize = 128;

/// Stored Redis value (1-variant seam for Phase 2 Hash/List/ZSet expansion).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum Value {
    String(Bytes),
}

/// Result of querying a key's remaining time-to-live (`TTL`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Ttl {
    /// Key does not exist (or was expired). Maps to `-2` in RESP.
    Missing,
    /// Key exists with no expiration set. Maps to `-1` in RESP.
    NoExpiry,
    /// Key exists with an expiration; remaining time rounded to nearest second.
    Seconds(u64),
}

#[derive(Debug, Clone)]
struct Entry {
    value: Value,
    expires_at: Option<Instant>,
}

/// Unlocked in-memory KV + TTL state (Seam #1).
///
/// All synchronous data commands execute directly against `&mut DbState` via
/// [`Db::with_state`], enabling atomic multi-command batches and point-in-time
/// snapshots in later phases without mutex re-entrancy.
#[derive(Debug, Default)]
pub(crate) struct DbState {
    entries: HashMap<String, Entry>,
    expirations: BTreeSet<(Instant, String)>,
}

impl DbState {
    /// Returns the value for `key` if present and not expired.
    /// Lazily evicts `key` if its expiration has passed.
    pub(crate) fn get(&mut self, key: &str) -> Option<Bytes> {
        if self.remove_if_expired(key) {
            return None;
        }
        let entry = self.entries.get(key)?;
        match &entry.value {
            Value::String(bytes) => Some(bytes.clone()),
        }
    }

    /// Inserts or overwrites `key` with `value` and optional relative `ttl`.
    ///
    /// If `key` previously had an expiration, its old entry in `expirations`
    /// MUST be removed before inserting any new expiration.
    pub(crate) fn set(&mut self, key: String, value: Bytes, ttl: Option<Duration>) {
        let new_expire = ttl.and_then(|dur| Instant::now().checked_add(dur));
        let entry = Entry {
            value: Value::String(value),
            expires_at: new_expire,
        };
        let old_expire = self
            .entries
            .insert(key.clone(), entry)
            .and_then(|old| old.expires_at);
        match (new_expire, old_expire) {
            (Some(new), Some(old)) => {
                self.expirations.remove(&(old, key.clone()));
                self.expirations.insert((new, key));
            }
            (None, None) => {}
            (None, Some(old)) => {
                self.expirations.remove(&(old, key));
            }
            (Some(new), None) => {
                self.expirations.insert((new, key));
            }
        }
    }

    /// Deletes `key`. Returns `true` only if `key` existed and was NOT already
    /// expired.
    pub(crate) fn del(&mut self, key: &str) -> bool {
        if self.remove_if_expired(key) {
            return false;
        }
        if let Some((key, entry)) = self.entries.remove_entry(key) {
            if let Some(expire) = entry.expires_at {
                self.expirations.remove(&(expire, key));
            }
            return true;
        }
        false
    }

    /// Returns `true` if `key` exists and is not expired (lazily evicting if
    /// expired).
    pub(crate) fn exists(&mut self, key: &str) -> bool {
        if self.remove_if_expired(key) {
            return false;
        }
        self.entries.contains_key(key)
    }

    /// Atomically increments (or decrements for negative `delta`) the base-10
    /// `i64` stored at `key`.
    ///
    /// # Semantics
    /// - Missing or expired key is treated as `0` and created with **no TTL**.
    /// - Existing live key MUST preserve its current TTL (if any).
    /// - Strict base-10 signed integer parsing: reject non-UTF8, whitespace,
    ///   leading `'+'`, non-digits, or out-of-range values without mutating.
    /// - Checked arithmetic: reject `i64` overflow/underflow without mutating.
    pub(crate) fn incr_by(&mut self, key: &str, delta: i64) -> Result<i64, Error> {
        self.remove_if_expired(key);
        match self.entries.get_mut(key) {
            None => {
                let entry = Entry {
                    value: Value::String(Bytes::from(delta.to_string())),
                    expires_at: None,
                };
                self.entries.insert(key.to_owned(), entry);
                Ok(delta)
            }
            Some(entry) => {
                let current = match &entry.value {
                    Value::String(bytes) => parse_i64_from_bytes(bytes)?,
                };
                let total = current
                    .checked_add(delta)
                    .context("incr/decr causes overflow/underflow")?;
                entry.value = Value::String(Bytes::from(total.to_string()));
                Ok(total)
            }
        }
    }

    /// Sets a relative expiration on an existing live `key`.
    ///
    /// # Semantics
    /// - Returns `false` if `key` does not exist or is already expired.
    /// - If `ttl.is_zero()` on a live key: immediately deletes the key (and any
    ///   old expiration tuple) and returns `true`.
    /// - Otherwise replaces any prior expiration tuple with `Instant::now() + ttl`
    ///   and returns `true`.
    pub(crate) fn expire(&mut self, key: &str, dur: Duration) -> bool {
        if self.remove_if_expired(key) {
            return false;
        }
        if dur.is_zero() {
            return match self.entries.remove_entry(key) {
                Some((key, entry)) => {
                    if let Some(expires_at) = entry.expires_at {
                        self.expirations.remove(&(expires_at, key));
                    }
                    true
                }
                None => false,
            };
        }
        let Some(entry) = self.entries.get_mut(key) else {
            return false;
        };
        let new_expire = Instant::now().checked_add(dur);
        let old_expire = mem::replace(&mut entry.expires_at, new_expire);
        match (new_expire, old_expire) {
            (Some(new), Some(old)) => {
                let mut tuple = (old, key.to_owned());
                self.expirations.remove(&tuple);
                tuple.0 = new;
                self.expirations.insert(tuple);
            }
            (None, None) => {}
            (None, Some(old)) => {
                let tuple = (old, key.to_owned());
                self.expirations.remove(&tuple);
            }
            (Some(new), None) => {
                let tuple = (new, key.to_owned());
                self.expirations.insert(tuple);
            }
        }
        true
    }

    /// Returns the [`Ttl`] status of `key` (lazily evicting if expired).
    ///
    /// Remaining duration is rounded to the nearest second:
    /// `(remaining.as_millis() + 500) / 1000`.
    pub(crate) fn ttl(&mut self, key: &str) -> Ttl {
        if self.remove_if_expired(key) {
            return Ttl::Missing;
        }
        let Some(entry) = self.entries.get(key) else {
            return Ttl::Missing;
        };
        let Some(expire_at) = entry.expires_at else {
            return Ttl::NoExpiry;
        };
        let remaining = expire_at.saturating_duration_since(Instant::now());
        let secs =
            u64::try_from(remaining.as_millis().saturating_add(500) / 1000).unwrap_or(u64::MAX);
        Ttl::Seconds(secs)
    }

    /// Returns the earliest scheduled expiration instant, if any (`O(1)`).
    pub(crate) fn next_expiration(&self) -> Option<Instant> {
        self.expirations.first().map(|entry| entry.0)
    }

    /// Removes all entries whose expiration is `<= Instant::now()` and returns
    /// the next remaining future expiration instant, if any.
    ///
    /// Defense-in-depth: only remove a key from `entries` if its stored
    /// `expires_at` matches the popped timestamp.
    pub(crate) fn purge_expired(&mut self) -> Option<Instant> {
        let when_scheduled = Instant::now();
        while let Some(entry) = self.expirations.first() {
            if entry.0 > when_scheduled {
                return Some(entry.0);
            }
            let Some((expires_at_set, key)) = self.expirations.pop_first() else {
                break;
            };
            if self.entries.get(&key).and_then(|ent| ent.expires_at) == Some(expires_at_set) {
                self.entries.remove(&key);
            }
        }
        None
    }

    /// Removes `key` from both `entries` and `expirations` if it exists and its
    /// `expires_at` is `<= Instant::now()`. Returns `true` if an expired key
    /// was evicted.
    fn remove_if_expired(&mut self, key: &str) -> bool {
        let Some(expire) = self.entries.get(key).and_then(|entry| entry.expires_at) else {
            return false;
        };
        if Instant::now() < expire {
            return false;
        }
        if let Some((key, _)) = self.entries.remove_entry(key) {
            self.expirations.remove(&(expire, key));
            return true;
        }
        false
    }

    #[cfg(test)]
    pub fn len(&self) -> usize {
        self.entries.len()
    }

    #[cfg(test)]
    pub fn expirations_len(&self) -> usize {
        self.expirations.len()
    }
}

/// Parses bytes into i64.
fn parse_i64_from_bytes(bytes: &Bytes) -> Result<i64, Error> {
    let st = str::from_utf8(bytes).context("not valid utf-8")?;
    if st.starts_with('+') {
        bail_other!("value is not a strict integer")
    }
    Ok(st.parse::<i64>().context("couldn't convert to i64")?)
}

struct DbInner {
    pub_sub: Mutex<HashMap<String, broadcast::Sender<Bytes>>>,
    state: Mutex<DbState>,
    ttl_notify: Arc<Notify>,
}

impl Drop for DbInner {
    fn drop(&mut self) {
        // Wake the background purge task so `weak.upgrade()` observes `None`
        // and exits promptly.
        self.ttl_notify.notify_one();
    }
}

/// Cloneable handle to the shared Redis database, active TTL purge task, and
/// Pub/Sub channel registry.
#[derive(Clone)]
pub struct Db {
    inner: Arc<DbInner>,
}

impl Default for Db {
    fn default() -> Self {
        Self::new()
    }
}

impl Db {
    /// Creates a new `Db` and spawns its single background TTL purge task.
    ///
    /// Must be called from within a Tokio runtime. When the last `Db` clone is
    /// dropped, the background purge task terminates automatically.
    pub fn new() -> Self {
        unimplemented!()
    }

    /// Executes `f` synchronously with exclusive access to [`DbState`].
    ///
    /// If `f` installs an expiration strictly earlier than the previous
    /// earliest expiration (or the first expiration when none existed), wakes
    /// the background purge task **after** releasing the mutex.
    pub(crate) fn with_state<F, R>(&self, closure: F) -> R
    where
        F: FnOnce(&mut DbState) -> R,
    {
        let mut state = self.inner.state.lock().expect("poisoned");
        let before = state.next_expiration();
        let out = closure(&mut state);
        let after = state.next_expiration();
        drop(state);
        let should_notify = match (before, after) {
            (Some(old), Some(new)) => new < old,
            (None, Some(_)) => true,
            _ => false,
        };
        if should_notify {
            self.inner.ttl_notify.notify_one();
        }
        out
    }

    pub fn is_empty(&self) -> bool {
        self.inner
            .state
            .lock()
            .expect("poisoned")
            .entries
            .is_empty()
    }

    pub fn len(&self) -> usize {
        self.inner.state.lock().expect("poisoned").entries.len()
    }

    pub fn expiration_count(&self) -> usize {
        self.inner.state.lock().expect("poisoned").expirations.len()
    }

    pub fn channel_count(&self) -> usize {
        self.inner.pub_sub.lock().expect("poisoned").len()
    }

    pub fn get(&self, key: &str) -> Option<Bytes> {
        self.with_state(|s| s.get(key))
    }

    pub fn set(&self, key: String, value: Bytes, ttl: Option<Duration>) {
        self.with_state(|s| s.set(key, value, ttl));
    }

    pub fn del(&self, key: &str) -> bool {
        self.with_state(|s| s.del(key))
    }

    pub fn exists(&self, key: &str) -> bool {
        self.with_state(|s| s.exists(key))
    }

    pub fn incr_by(&self, key: &str, delta: i64) -> Result<i64, Error> {
        self.with_state(|s| s.incr_by(key, delta))
    }

    pub fn expire(&self, key: &str, ttl: Duration) -> bool {
        self.with_state(|s| s.expire(key, ttl))
    }

    pub fn ttl(&self, key: &str) -> Ttl {
        self.with_state(|s| s.ttl(key))
    }

    /// Subscribes to `channel`, creating the broadcast channel if needed.
    pub fn subscribe(&self, channel: &str) -> broadcast::Receiver<Bytes> {
        let mut pub_sub = self.inner.pub_sub.lock().expect("poisoned");
        match pub_sub.get(channel) {
            Some(sender) => sender.subscribe(),
            None => {
                let (tx, rx) = broadcast::channel(PUBSUB_CHANNEL_CAPACITY);
                pub_sub.insert(channel.to_owned(), tx);
                rx
            }
        }
    }

    /// Publishes `payload` to `channel` and returns the number of active
    /// subscribers that received it.
    ///
    /// If the channel exists in the map but has zero remaining receivers,
    /// removes the dead entry and returns `0`.
    pub fn publish(&self, channel: &str, payload: Bytes) -> usize {
        let mut pub_sub = self.inner.pub_sub.lock().expect("poisoned");
        if let Some(sender) = pub_sub.get(channel) {
            match sender.send(payload) {
                Ok(count) => return count,
                Err(_) => {
                    pub_sub.remove(channel);
                }
            }
        }
        0
    }

    /// Removes `channel` from the registry if it currently has zero active
    /// receivers (called when a subscriber unsubscribes or disconnects).
    pub fn prune_channel(&self, channel: &str) {
        let mut pub_sub = self.inner.pub_sub.lock().expect("poisoned");
        if let Some(sender) = pub_sub.get(channel)
            && sender.receiver_count() == 0
        {
            pub_sub.remove(channel);
        }
    }
}

/// Background task that sleeps until the earliest key expiration or a
/// [`Notify`] wakeup, purging due keys without holding `Arc<DbInner>` across
/// `.await` points.
async fn purge_expired_tasks(weak: Weak<DbInner>, notify: Arc<Notify>) {
    todo!("loop: upgrade Weak, purge_expired under lock, drop Arc, sleep_until/notified select!")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn lazy_eviction_handles_all_operations_without_background_task() {
        // Test DbState directly so NO background purge task is running.
        let mut state = DbState::default();
        let short = Some(Duration::from_millis(25));

        for key in ["a", "b", "c", "d", "e"] {
            state.set(key.to_owned(), Bytes::from_static(b"42"), short);
        }
        assert_eq!(state.len(), 5);
        assert_eq!(state.expirations_len(), 5);

        tokio::time::sleep(Duration::from_millis(50)).await;

        assert_eq!(state.get("a"), None);
        assert!(!state.exists("b"));
        // Expired key must NOT count as deleted.
        assert!(!state.del("c"));
        assert_eq!(state.ttl("d"), Ttl::Missing);
        // Expired key treated as missing on INCR -> starts at 1 with no TTL.
        assert_eq!(state.incr_by("e", 1).unwrap(), 1);
        assert_eq!(state.ttl("e"), Ttl::NoExpiry);

        assert_eq!(state.len(), 1);
        assert_eq!(state.expirations_len(), 0);
    }

    #[tokio::test]
    async fn dropping_last_db_handle_stops_background_purge_task() {
        let db = Db::new();
        db.set(
            "k".to_owned(),
            Bytes::from_static(b"v"),
            Some(Duration::from_secs(60)),
        );
        // Let the purge task park on sleep_until.
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Purge task must NOT hold a strong Arc<DbInner> while parked.
        assert_eq!(Arc::strong_count(&db.inner), 1);

        // Held by: db.inner + purge_expired_tasks + this test.
        let notify = Arc::clone(&db.inner.ttl_notify);
        assert_eq!(Arc::strong_count(&notify), 3);

        let weak = Arc::downgrade(&db.inner);
        drop(db);
        tokio::time::sleep(Duration::from_millis(15)).await;

        assert!(weak.upgrade().is_none());
        // Drops 3 -> 2 on DbInner::drop, then 2 -> 1 only once purge_expired_tasks exits.
        assert_eq!(Arc::strong_count(&notify), 1);
    }
}
