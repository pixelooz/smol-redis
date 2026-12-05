#[cfg(test)]
mod tests {
    use std::time::Duration;

    use bytes::Bytes;
    use tokio::sync::broadcast::error::{RecvError, TryRecvError};

    use crate::db::{Db, PUBSUB_CHANNEL_CAPACITY, Ttl};

    #[tokio::test]
    async fn kv_set_get_overwrite_del_exists() {
        let db = Db::new();

        assert_eq!(db.get("k"), None);
        assert!(!db.exists("k"));
        assert!(!db.del("k"));

        db.set("k".to_owned(), Bytes::from_static(b"hello"), None);
        assert!(db.exists("k"));
        assert_eq!(db.get("k"), Some(Bytes::from_static(b"hello")));

        // Overwrite with binary payload containing NUL and CRLF.
        let bin = Bytes::from_static(b"\0\r\n\xff");
        db.set("k".to_owned(), bin.clone(), None);
        assert_eq!(db.get("k"), Some(bin));

        assert!(db.del("k"));
        assert!(!db.del("k"));
        assert!(!db.exists("k"));
        assert_eq!(db.len(), 0);
    }

    #[tokio::test]
    async fn incr_by_missing_existing_negative_and_preserves_ttl() {
        let db = Db::new();

        assert_eq!(db.incr_by("c", 1).unwrap(), 1);
        assert_eq!(db.get("c"), Some(Bytes::from_static(b"1")));
        assert_eq!(db.ttl("c"), Ttl::NoExpiry);

        assert_eq!(db.incr_by("c", -1).unwrap(), 0);
        assert_eq!(db.incr_by("c", -1).unwrap(), -1);
        assert_eq!(db.get("c"), Some(Bytes::from_static(b"-1")));

        // TTL must survive INCR/DECR on an existing live key.
        db.set(
            "with_ttl".to_owned(),
            Bytes::from_static(b"10"),
            Some(Duration::from_secs(10)),
        );
        assert_eq!(db.incr_by("with_ttl", 1).unwrap(), 11);
        assert!(matches!(db.ttl("with_ttl"), Ttl::Seconds(9..=10)));
        assert_eq!(db.expiration_count(), 1);
    }

    #[tokio::test]
    async fn incr_by_rejects_invalid_values_and_overflow_without_mutating() {
        let db = Db::new();

        for bad in [b"abc".as_slice(), b"", b" 1", b"1 ", b"+5", b"1.5"] {
            db.set("bad".to_owned(), Bytes::copy_from_slice(bad), None);
            assert!(db.incr_by("bad", 1).is_err(), "expected error for {bad:?}");
            assert_eq!(db.get("bad"), Some(Bytes::copy_from_slice(bad)));
        }

        // i64::MAX overflow preserves value and TTL.
        db.set(
            "max".to_owned(),
            Bytes::from(i64::MAX.to_string()),
            Some(Duration::from_secs(10)),
        );
        assert!(db.incr_by("max", 1).is_err());
        assert_eq!(db.get("max"), Some(Bytes::from(i64::MAX.to_string())));
        assert!(matches!(db.ttl("max"), Ttl::Seconds(9..=10)));

        // i64::MIN underflow preserves value.
        db.set("min".to_owned(), Bytes::from(i64::MIN.to_string()), None);
        assert!(db.incr_by("min", -1).is_err());
        assert_eq!(db.get("min"), Some(Bytes::from(i64::MIN.to_string())));
    }

    #[tokio::test]
    async fn expire_semantics_and_expiration_index_hygiene() {
        let db = Db::new();

        assert!(!db.expire("missing", Duration::from_secs(5)));
        assert!(!db.expire("missing", Duration::ZERO));

        db.set("k".to_owned(), Bytes::from_static(b"v"), None);
        assert_eq!(db.ttl("k"), Ttl::NoExpiry);

        assert!(db.expire("k", Duration::from_secs(10)));
        assert!(matches!(db.ttl("k"), Ttl::Seconds(9..=10)));
        assert_eq!(db.expiration_count(), 1);

        // Updating TTL must replace (not leak) the old expiration tuple.
        assert!(db.expire("k", Duration::from_secs(20)));
        assert!(matches!(db.ttl("k"), Ttl::Seconds(19..=20)));
        assert_eq!(db.expiration_count(), 1);

        // Overwriting without TTL must clear the expiration tuple.
        db.set("k".to_owned(), Bytes::from_static(b"v2"), None);
        assert_eq!(db.ttl("k"), Ttl::NoExpiry);
        assert_eq!(db.expiration_count(), 0);

        // EXPIRE with Duration::ZERO immediately deletes an existing live key.
        assert!(db.expire("k", Duration::from_secs(10)));
        assert!(db.expire("k", Duration::ZERO));
        assert!(!db.exists("k"));
        assert_eq!(db.len(), 0);
        assert_eq!(db.expiration_count(), 0);
        assert!(!db.expire("k", Duration::ZERO));
    }

    #[tokio::test]
    async fn active_background_purge_evicts_unaccessed_keys() {
        let db = Db::new();
        db.set(
            "ephemeral".to_owned(),
            Bytes::from_static(b"bye"),
            Some(Duration::from_millis(35)),
        );

        // Do NOT touch the key via get/exists; wait for active purge.
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(db.len(), 0);
        assert_eq!(db.expiration_count(), 0);
    }

    #[tokio::test]
    async fn active_purge_reschedules_when_earlier_ttl_arrives() {
        let db = Db::new();

        // First park the purge task on a long 60s deadline.
        db.set(
            "long".to_owned(),
            Bytes::from_static(b"stay"),
            Some(Duration::from_secs(60)),
        );
        tokio::time::sleep(Duration::from_millis(15)).await;

        // Now insert a much shorter deadline; Notify must wake and reschedule.
        db.set(
            "short".to_owned(),
            Bytes::from_static(b"go"),
            Some(Duration::from_millis(35)),
        );
        tokio::time::sleep(Duration::from_millis(100)).await;

        assert_eq!(db.len(), 1);
        assert_eq!(db.expiration_count(), 1);
        assert_eq!(db.get("long"), Some(Bytes::from_static(b"stay")));
    }

    #[tokio::test]
    async fn active_purge_does_not_evict_overwritten_persistent_key() {
        let db = Db::new();

        db.set(
            "k".to_owned(),
            Bytes::from_static(b"temp"),
            Some(Duration::from_millis(35)),
        );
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
        assert_eq!(db.channel_count(), 0);
        assert_eq!(db.publish("news", Bytes::from_static(b"late")), 0);

        // Even without explicit prune, publish removes a dead channel entry.
        drop(rx3);
        assert_eq!(db.publish("other", Bytes::from_static(b"late")), 0);
        assert_eq!(db.channel_count(), 0);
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
        assert_eq!(
            rx.recv().await.unwrap(),
            Bytes::from(format!("msg-{overflow}"))
        );
    }
}
