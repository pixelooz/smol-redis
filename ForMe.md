Read these **module by module** right before you design each file—about **60 minutes total** across all of Phase 1. Each entry notes the exact sections that matter and
what to skip.

---

### 1. `src/connection.rs` (~15 min)

- **[Tokio Tutorial: I/O](https://tokio.rs/tokio/tutorial/io) & [Framing](https://tokio.rs/tokio/tutorial/framing):** Read **Buffered reads** and **Buffered
  writes**—specifically the parse-before-read loop, why `read_buf` returning `0` distinguishes clean EOF from mid-frame truncation, and why `flush()` belongs on
  `write_frame`. Skip `BufWriter` bypass optimizations.
- **[`bytes::BytesMut`](https://docs.rs/bytes/latest/bytes/struct.BytesMut.html):** Read only the top-level memory layout overview (shared backing buffer + internal
  offset + slice length) so you understand how `advance()` consumes frames in $O(1)$.

---

### 2. `src/cmd.rs` (~10 min — lookup reference)

Don't read these top-to-bottom; check only the exact wire contracts and edge-case return values:

- **[`SET`](https://redis.io/docs/latest/commands/set/):** Verify `EX` (seconds), `PX` (milliseconds), and `+OK` return semantics. Skip `NX`, `XX`, `GET`, `KEEPTTL`, and
  conditional flags.
- **[`INCR`](https://redis.io/docs/latest/commands/incr/):** Verify missing-key initialization (`0` before incrementing), `i64` range/overflow errors, and non-integer
  error behavior.
- **[`EXPIRE`](https://redis.io/docs/latest/commands/expire/) & [`TTL`](https://redis.io/docs/latest/commands/ttl/):** Check integer return values (`1`/`0` for `EXPIRE`;
  remaining seconds vs. missing/no-expiry sentinels for `TTL`). Skip `NX`/`XX`/`GT`/`LT`.
- **[Redis Pub/Sub](https://redis.io/docs/latest/develop/pubsub/):** Read only **Delivery semantics** (at-most-once) and **Format of pushed messages** (3-element arrays
  for `subscribe`, `unsubscribe`, and `message`, plus exiting Pub/Sub mode when active subscription count hits `0`). Skip `PSUBSCRIBE` and Sharded Pub/Sub.

---

### 3. `src/db.rs` (~20 min)

- **[Tokio Tutorial: Shared State](https://tokio.rs/tokio/tutorial/shared-state):** Read **On using `std::sync::Mutex` and `tokio::sync::Mutex**` and **Holding a
  `MutexGuard` across an `.await**`—especially wrapping the lock inside synchronous struct methods so guards never cross `.await`. Skip mutex sharding.
- **[`tokio::sync::Notify`](https://docs.rs/tokio/latest/tokio/sync/struct.Notify.html):** Read how `notify_one()` stores at most a single permit and how `notified()`
  consumes it—this is what prevents lost wakeups in your background TTL purge task.
- **[`tokio::time`](https://docs.rs/tokio/latest/tokio/time/index.html) & [`sleep_until`](https://docs.rs/tokio/latest/tokio/time/fn.sleep_until.html):** Skim
  `sleep_until` for the purge loop and `pause()` / `resume()` (`test-util`) for deterministic time-travel TTL tests.
- **[`tokio::sync::broadcast`](https://docs.rs/tokio/latest/tokio/sync/broadcast/index.html):** Read **Lagging** (power-of-two ring buffer, `RecvError::Lagged(n)`
  advancing the cursor without closing the channel) and **Closing** (`RecvError::Closed` once all senders drop).

---

### 4. `src/server.rs` & `src/main.rs` (~15 min)

- **[Tokio Tutorial: Select](https://tokio.rs/tokio/tutorial/select) & [`tokio::select!` API Docs](https://docs.rs/tokio/latest/tokio/macro.select.html):** Read random
  branch selection vs. `biased;`, pattern-matched branch disabling, and the entire **Cancellation safety** section.
- **[`tokio::sync::Semaphore`](https://docs.rs/tokio/latest/tokio/sync/struct.Semaphore.html):** Read only `acquire_owned()` with `Arc<Semaphore>` for capping concurrent
  incoming connections.
- **[Tokio Topic: Graceful Shutdown](https://tokio.rs/tokio/topics/shutdown):** Read the 3-part shutdown pattern (detect via `tokio::signal::ctrl_c()`, broadcast stop,
  wait for tasks to finish). Note that the guide's snippets now use `tokio_util`'s `CancellationToken` and `TaskTracker`; since we excluded `tokio-util`, map those
  directly to dropping `broadcast::Sender` and draining an `mpsc::Receiver` until `None`.
- **Two quick lookups when you hit them:** `tokio::task::JoinSet` (for managing per-client Pub/Sub forwarder tasks cleanly) and
  [Tokio Topic: Unit Testing](https://tokio.rs/tokio/topics/testing) when writing async tests.

### What to Explicitly Ignore Right Now

Skip Tokio's _Streams_, _Async in depth_, _Tracing_, and _Bridging with sync code_ chapters, and do not touch Redis Persistence, Transactions, or Replication docs until
Phase 1 compiles and passes against real `redis-cli`.
