use std::collections::{BTreeSet, HashMap};
use std::sync::{Arc, Mutex, Weak};
use std::time::Duration;

use anyhow::Result;
use bytes::Bytes;
use tokio::sync::{Notify, broadcast};
use tokio::time::Instant;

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
        self.remove_if_expired(&key);
        let expires_at = match ttl {
            Some(ttl) => Instant::now().checked_add(ttl),
            None => None,
        };
        let entry = Entry {
            value: Value::String(value),
            expires_at,
        };
        self.entries.insert(key.clone(), entry);
        if let Some(expiration) = expires_at {
            self.expirations.insert((expiration, key));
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
    pub(crate) fn incr_by(&mut self, key: &str, delta: i64) -> Result<i64> {
        todo!("lazy-evict, parse strict i64, checked_add, update value preserving TTL")
    }

    /// Sets a relative expiration on an existing live `key`.
    ///
    /// # Semantics
    /// - Returns `false` if `key` does not exist or is already expired.
    /// - If `ttl.is_zero()` on a live key: immediately deletes the key (and any
    ///   old expiration tuple) and returns `true`.
    /// - Otherwise replaces any prior expiration tuple with `Instant::now() + ttl`
    ///   and returns `true`.
    pub(crate) fn expire(&mut self, key: &str, ttl: Duration) -> bool {
        todo!("lazy-evict; handle missing, zero-duration immediate delete, or expiration update")
    }

    /// Returns the [`Ttl`] status of `key` (lazily evicting if expired).
    ///
    /// Remaining duration is rounded to the nearest second:
    /// `(remaining.as_millis() + 500) / 1000`.
    pub(crate) fn ttl(&mut self, key: &str) -> Ttl {
        todo!("lazy-evict; return Missing, NoExpiry, or rounded Seconds")
    }

    /// Returns the earliest scheduled expiration instant, if any (`O(1)`).
    pub(crate) fn next_expiration(&self) -> Option<Instant> {
        todo!("self.expirations.first().map(...)")
    }

    /// Removes all entries whose expiration is `<= Instant::now()` and returns
    /// the next remaining future expiration instant, if any.
    ///
    /// Defense-in-depth: only remove a key from `entries` if its stored
    /// `expires_at` matches the popped timestamp.
    pub(crate) fn purge_expired(&mut self) -> Option<Instant> {
        todo!("pop due tuples from expirations, verify timestamp match, remove from entries")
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

struct DbInner {
    state: Mutex<DbState>,
    pub_sub: Mutex<HashMap<String, broadcast::Sender<Bytes>>>,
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
    pub(crate) fn with_state<F, R>(&self, f: F) -> R
    where
        F: FnOnce(&mut DbState) -> R,
    {
        todo!("lock state, record before/after next_expiration, drop lock, conditionally notify")
    }

    pub fn is_empty(&self) -> bool {
        self.inner.state.lock().expect("poisoned").entries.is_empty()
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

    pub fn incr_by(&self, key: &str, delta: i64) -> Result<i64> {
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
        todo!("lock pub_sub; subscribe to existing Sender or insert new broadcast::channel")
    }

    /// Publishes `payload` to `channel` and returns the number of active
    /// subscribers that received it.
    ///
    /// If the channel exists in the map but has zero remaining receivers,
    /// removes the dead entry and returns `0`.
    pub fn publish(&self, channel: &str, payload: Bytes) -> usize {
        todo!("lock pub_sub; send on Sender; prune dead entry on SendError")
    }

    /// Removes `channel` from the registry if it currently has zero active
    /// receivers (called when a subscriber unsubscribes or disconnects).
    pub fn prune_channel(&self, channel: &str) {
        todo!("lock pub_sub; remove channel if receiver_count() == 0")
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
        db.set("k".to_owned(), Bytes::from_static(b"v"), Some(Duration::from_secs(60)));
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
