#[cfg(test)]
mod tests {
    use std::{sync::Arc, time::Duration};

    use bytes::Bytes;
    use tokio::sync::broadcast::error::{RecvError, TryRecvError};

    use crate::db::{Db, DbState, PUBSUB_CHANNEL_CAPACITY, Ttl};

    #[test]
    fn kv_set_get_overwrite_del_exists() {
        let mut state = DbState::default();

        assert_eq!(state.get("k"), None);
        assert!(!state.exists("k"));
        assert!(!state.del("k"));

        state.set("k".to_owned(), Bytes::from_static(b"hello"), None);
        assert!(state.exists("k"));
        assert_eq!(state.get("k"), Some(Bytes::from_static(b"hello")));

        // Overwrite with binary payload containing NUL and CRLF.
        let bin = Bytes::from_static(b"\0\r\n\xff");
        state.set("k".to_owned(), bin.clone(), None);
        assert_eq!(state.get("k"), Some(bin));

        assert!(state.del("k"));
        assert!(!state.del("k"));
        assert!(!state.exists("k"));
        assert_eq!(state.len(), 0);
    }

    #[test]
    fn incr_by_missing_existing_negative_and_preserves_ttl() {
        let mut state = DbState::default();

        assert_eq!(state.incr_by("c", 1).unwrap(), 1);
        assert_eq!(state.get("c"), Some(Bytes::from_static(b"1")));
        assert_eq!(state.ttl("c"), Ttl::NoExpiry);

        assert_eq!(state.incr_by("c", -1).unwrap(), 0);
        assert_eq!(state.incr_by("c", -1).unwrap(), -1);
        assert_eq!(state.get("c"), Some(Bytes::from_static(b"-1")));

        // TTL must survive INCR/DECR on an existing live key.
        state.set("with_ttl".to_owned(), Bytes::from_static(b"10"), Some(Duration::from_secs(10)));
        assert_eq!(state.incr_by("with_ttl", 1).unwrap(), 11);
        assert!(matches!(state.ttl("with_ttl"), Ttl::Seconds(9..=10)));
        assert_eq!(state.expirations_len(), 1);
    }

    #[test]
    fn incr_by_rejects_invalid_values_and_overflow_without_mutating() {
        let mut state = DbState::default();

        for bad in [b"abc".as_slice(), b"", b" 1", b"1 ", b"+5", b"1.5"] {
            state.set("bad".to_owned(), Bytes::copy_from_slice(bad), None);
            assert!(state.incr_by("bad", 1).is_err(), "expected error for {bad:?}");
            assert_eq!(state.get("bad"), Some(Bytes::copy_from_slice(bad)));
        }

        // i64::MAX overflow preserves value and TTL.
        state.set("max".to_owned(), Bytes::from(i64::MAX.to_string()), Some(Duration::from_secs(10)));
        assert!(state.incr_by("max", 1).is_err());
        assert_eq!(state.get("max"), Some(Bytes::from(i64::MAX.to_string())));
        assert!(matches!(state.ttl("max"), Ttl::Seconds(9..=10)));

        // i64::MIN underflow preserves value.
        state.set("min".to_owned(), Bytes::from(i64::MIN.to_string()), None);
        assert!(state.incr_by("min", -1).is_err());
        assert_eq!(state.get("min"), Some(Bytes::from(i64::MIN.to_string())));
    }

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

    #[test]
    fn expire_semantics_and_expiration_index_hygiene() {
        let mut state = DbState::default();

        assert!(!state.expire("missing", Duration::from_secs(5)));
        assert!(!state.expire("missing", Duration::ZERO));

        state.set("k".to_owned(), Bytes::from_static(b"v"), None);
        assert_eq!(state.ttl("k"), Ttl::NoExpiry);

        assert!(state.expire("k", Duration::from_secs(10)));
        assert!(matches!(state.ttl("k"), Ttl::Seconds(9..=10)));
        assert_eq!(state.expirations_len(), 1);

        // Updating TTL must replace (not leak) the old expiration tuple.
        assert!(state.expire("k", Duration::from_secs(20)));
        assert!(matches!(state.ttl("k"), Ttl::Seconds(19..=20)));
        assert_eq!(state.expirations_len(), 1);

        // Overwriting without TTL must clear the expiration tuple.
        state.set("k".to_owned(), Bytes::from_static(b"v2"), None);
        assert_eq!(state.ttl("k"), Ttl::NoExpiry);
        assert_eq!(state.expirations_len(), 0);

        // EXPIRE with Duration::ZERO immediately deletes an existing live key.
        assert!(state.expire("k", Duration::from_secs(10)));
        assert!(state.expire("k", Duration::ZERO));
        assert!(!state.exists("k"));
        assert_eq!(state.len(), 0);
        assert_eq!(state.expirations_len(), 0);
        assert!(!state.expire("k", Duration::ZERO));
    }

    #[tokio::test]
    async fn active_background_purge_evicts_unaccessed_keys() {
        let db = Db::new();
        db.set("ephemeral".to_owned(), Bytes::from_static(b"bye"), Some(Duration::from_millis(35)));

        // Do NOT touch the key via get/exists; wait for active purge.
        tokio::time::sleep(Duration::from_millis(100)).await;

        let (entries_len, exp_len) = db.with_state(|s| (s.len(), s.expirations_len()));
        assert_eq!(entries_len, 0);
        assert_eq!(exp_len, 0);
    }

    #[tokio::test]
    async fn active_purge_reschedules_when_earlier_ttl_arrives() {
        let db = Db::new();

        // First park the purge task on a long 60s deadline.
        db.set("long".to_owned(), Bytes::from_static(b"stay"), Some(Duration::from_secs(60)));
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Now insert a much shorter deadline; Notify must wake and reschedule.
        db.set("short".to_owned(), Bytes::from_static(b"go"), Some(Duration::from_millis(35)));
        tokio::time::sleep(Duration::from_millis(100)).await;

        let (entries_len, exp_len) = db.with_state(|s| (s.len(), s.expirations_len()));
        assert_eq!(entries_len, 1);
        assert_eq!(exp_len, 1);
        assert_eq!(db.get("long"), Some(Bytes::from_static(b"stay")));
    }

    #[tokio::test]
    async fn active_purge_does_not_evict_overwritten_persistent_key() {
        let db = Db::new();

        db.set("k".to_owned(), Bytes::from_static(b"temp"), Some(Duration::from_millis(35)));
        db.set("k".to_owned(), Bytes::from_static(b"persist"), None);

        tokio::time::sleep(Duration::from_millis(80)).await;

        assert_eq!(db.get("k"), Some(Bytes::from_static(b"persist")));
        assert_eq!(db.ttl("k"), Ttl::NoExpiry);
    }

    #[tokio::test]
    async fn pubsub_fanout_counts_and_dead_channel_cleanup() {
        let db = Db::new();

        assert_eq!(db.publish("news", Bytes::from_static(b"nobody")), 0);

        let mut rx1 = db.subscribe("news");
        let mut rx2 = db.subscribe("news");
        let mut rx3 = db.subscribe("other");

        assert_eq!(db.publish("news", Bytes::from_static(b"breaking")), 2);
        assert_eq!(rx1.recv().await.unwrap(), Bytes::from_static(b"breaking"));
        assert_eq!(rx2.recv().await.unwrap(), Bytes::from_static(b"breaking"));
        assert!(matches!(rx3.try_recv(), Err(TryRecvError::Empty)));

        // Explicit prune removes channel once all receivers drop.
        drop(rx1);
        drop(rx2);
        db.prune_channel("news");
        assert!(!db.inner.pub_sub.lock().unwrap().contains_key("news"));
        assert_eq!(db.publish("news", Bytes::from_static(b"late")), 0);

        // Even without explicit prune, publish removes a dead channel entry.
        drop(rx3);
        assert_eq!(db.publish("other", Bytes::from_static(b"late")), 0);
        assert!(!db.inner.pub_sub.lock().unwrap().contains_key("other"));
    }

    #[tokio::test]
    async fn pubsub_slow_subscriber_receives_lagged_error() {
        let db = Db::new();
        let mut rx = db.subscribe("burst");

        let overflow = 5;
        for i in 0..(PUBSUB_CHANNEL_CAPACITY + overflow) {
            assert_eq!(db.publish("burst", Bytes::from(format!("msg-{i}"))), 1);
        }

        assert_eq!(rx.recv().await, Err(RecvError::Lagged(overflow as u64)));
        assert_eq!(rx.recv().await.unwrap(), Bytes::from(format!("msg-{overflow}")));
    }

    #[tokio::test]
    async fn dropping_last_db_handle_stops_background_purge_task() {
        let db = Db::new();
        db.set("k".to_owned(), Bytes::from_static(b"v"), Some(Duration::from_secs(60)));
        // Let the purge task park on sleep_until.
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Purge task must NOT hold a strong Arc<DbInner> while parked.
        assert_eq!(Arc::strong_count(&db.inner), 1);

        let weak = Arc::downgrade(&db.inner);
        drop(db);
        tokio::time::sleep(Duration::from_millis(15)).await;

        assert!(weak.upgrade().is_none());
    }
}
