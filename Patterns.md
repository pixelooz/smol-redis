### 1. Work-Stealing Tasks & `Send + 'static` (`server.rs`)

When you call `tokio::spawn`, you are not spawning an OS thread—you are allocating a tiny state-machine `Task` on the heap and pushing it onto a worker thread's
`Run queue`.

Notice the **Steal** arrow at the bottom: whenever one **Processor** (OS worker thread) empties its **Run queue**, it steals a pending **Task** from a busy **Processor**.
That single design choice dictates two compiler bounds you will hit constantly:

- **`Send`:** A task can start on Thread 1, hit `.await`, get stolen, and resume on Thread 2. Every variable live across an `.await` point becomes a field in the
  compiler-generated future struct, so every one of them must implement `Send`.
- **`'static`:** A spawned task can outlive the function that spawned it, so it cannot borrow local stack variables. You move owned data or cloned `Arc` handles into the
  `async move` block.

```rust
// Industry pattern: clone cheap Arc handles outside, move them in.
let db = db.clone();
tokio::spawn(async move {
    handle_connection(socket, db).await;
});

```

---

### 2. Non-Blocking Buffered I/O (`connection.rs`)

Tokio's `TcpStream` puts the underlying OS socket in non-blocking mode (`O_NONBLOCK`) and registers its file descriptor with the OS reactor (`kqueue` on macOS, `epoll` on
Linux).

When you call `stream.read_buf(&mut buf).await`:

1. Tokio attempts a non-blocking `read()` syscall directly into `buf`'s spare capacity (no zero-initialization overhead).
2. If the kernel buffer has data, it returns `Ok(n)` immediately without yielding.
3. If the kernel returns `EAGAIN` (`WouldBlock`), Tokio registers the task's `Waker` with the reactor and yields `Poll::Pending` so the worker thread can poll other
   clients.
4. When the kernel notifies readiness, the reactor wakes the task and pushes it back onto a `Run queue`.

```rust
// Industry framing loop: ALWAYS try parsing before reading from the socket.
// Otherwise pipelined bytes already sitting in `buf` stall waiting for a packet that never arrives.
loop {
    if let Some(frame) = try_parse_frame(&mut buf)? {
        return Ok(Some(frame));
    }

    // `0` bytes read means TCP FIN (peer closed write half).
    if stream.read_buf(&mut buf).await? == 0 {
        return if buf.is_empty() {
            Ok(None) // Clean disconnect on a frame boundary
        } else {
            Err(anyhow!("peer closed mid-frame"))
        };
    }
}

```

---

### 3. `std::sync::Mutex` Over `tokio::sync::Mutex` (`db.rs`)

A common misconception is that async code should always use `tokio::sync::Mutex`. In production Rust, **`std::sync::Mutex` is the default** for protecting in-memory data
structures (`HashMap`, `BTreeSet`, counters).

- **Why:** An async mutex allocates and coordinates through Tokio's scheduler; a sync mutex takes ~15 nanoseconds uncontended. As long as your critical section does pure
  CPU work and **never `.await`s while holding the lock**, blocking for a few nanoseconds will not stall the runtime.
- **Built-in compiler guardrail:** `std::sync::MutexGuard` is `!Send`. If you accidentally leave a guard alive across an `.await` inside a `tokio::spawn`, Rust refuses to
  compile it—saving you from subtle deadlocks.

```rust
// Isolate lock acquisition in a tight scope (or a sync helper method) so the guard
// drops before any `.await`.
let maybe_val = {
    let mut state = shared.lock().unwrap();
    state.entries.get(key).cloned()
}; // MutexGuard dropped here

conn.write_frame(&reply_for(maybe_val)).await?;

```

Use `tokio::sync::Mutex` only when an I/O resource itself must be locked across `.await` calls (such as sharing a single `TcpStream` writer between tasks).

---

### 4. Event-Driven Timers Without Task Explosion (`db.rs`)

Spawning a timer task per expiring key (`tokio::spawn(async { sleep(ttl).await; ... })`) breaks down under load: 1 million keys create 1 million heap-allocated tasks that
linger even after keys are deleted or overwritten.

The production pattern used in caches, brokers, and schedulers is **one background task + an ordered index (`BTreeSet`) + `tokio::sync::Notify**`:

- The background task purges all keys whose deadline has passed, then peeks at the earliest remaining `(Instant, Key)` in the `BTreeSet`.
- It sleeps until that exact deadline using `tokio::time::sleep_until(when)`—or parks indefinitely on `notify.notified().await` if no keys have TTLs.
- Whenever `SET ... EX` or `EXPIRE` inserts a deadline _earlier_ than the current earliest entry, it calls `notify.notify_one()`.

```rust
loop {
    match purge_expired_and_peek_next(&db) {
        Some(when) => {
            tokio::select! {
                _ = tokio::time::sleep_until(when) => {}
                _ = notify.notified() => {} // Woken early by a sooner TTL (or shutdown)
            }
        }
        None => {
            notify.notified().await;
        }
    }
}

```

> **Why `Notify` beats raw condition variables:** `Notify` buffers a single permit. If a writer calls `notify_one()` in the tiny window _after_
> `purge_expired_and_peek_next` unlocks the mutex and _before_ the background task enters `select!`, that permit is stored—so `notify.notified()` resolves immediately on
> the first poll instead of losing the wakeup and sleeping past the new deadline.

---

### 5. Multiplexing & Cancellation Safety (`tokio::select!`) (`db.rs`, Pub/Sub, `server.rs`)

`tokio::select!` polls multiple futures concurrently **on the same task**—no extra spawn and no mutex needed between branches. Whichever branch completes first executes
its body; **every other branch's future is immediately dropped (cancelled)**.

This makes **cancellation safety** the single most important concept in async Rust: if a future is dropped mid-`.await`, did it silently lose data or corrupt protocol
state?

| Future                                 | Cancellation-safe? | Why                                                                                        |
| -------------------------------------- | ------------------ | ------------------------------------------------------------------------------------------ |
| `TcpListener::accept()`                | **Yes**            | Either returns a socket or nothing was accepted.                                           |
| `Notify::notified()` / `sleep_until()` | **Yes**            | Pure wakeup signals with no payload to lose.                                               |
| `broadcast::Receiver::recv()`          | **Yes**            | Internal cursor only advances when `recv()` returns `Ok`.                                  |
| `stream.read_buf(&mut self.buf)`       | **Yes**            | Any bytes already read stay safely inside `self.buf` (which outlives the dropped future).  |
| `stream.write_all(bytes)`              | **No**             | Might write 4 of 20 bytes before cancellation, leaving the peer with a half-written frame. |

Because your `Connection` stores `read_buf: BytesMut` as a struct field (not a local variable inside `read_frame`), `conn.read_frame()` becomes **cancellation-safe**.
That lets a subscribed Pub/Sub client safely multiplex client commands and incoming channel broadcasts on one task:

```rust
tokio::select! {
    // Branch 1: client sent UNSUBSCRIBE or PING
    res = conn.read_frame() => { ... }
    // Branch 2: a publisher pushed a message to a subscribed channel
    msg = pubsub_rx.recv() => { ... }
    // Branch 3: server initiated graceful shutdown
    _ = shutdown_rx.recv() => break,
}

```

---

### 6. Bounded Fan-Out & Slow Consumers (`tokio::sync::broadcast`) (`db.rs`, `server.rs`)

`tokio::sync::broadcast` is a fixed-capacity ring buffer where every active `Receiver` keeps its own read index. Pushing a `Bytes` payload clones only a reference count
(`O(1)`), making it ideal for Redis Pub/Sub.

In production, unbounded channels are a ticking OOM bomb: one stalled client stops reading, and memory grows until the kernel kills the server. `broadcast` prevents OOM
by overwriting the oldest ring slot when full—and signaling the slow receiver with `RecvError::Lagged(n)`:

```rust
match rx.recv().await {
    Ok(msg) => conn.write_frame(&msg).await?,
    Err(broadcast::error::RecvError::Lagged(skipped)) => {
        // Receiver cursor has already jumped forward to the oldest remaining message.
        // Industry policy: log/metric and continue, or disconnect the slow consumer.
        eprintln!("subscriber lagged by {skipped} messages");
    }
    Err(broadcast::error::RecvError::Closed) => break,
}

```

Never call `.unwrap()` on `broadcast::Receiver::recv()`—a single slow client will panic your handler task.

---

### 7. RAII Backpressure (`tokio::sync::Semaphore`) (`server.rs`)

An uncapped accept loop lets a connection flood exhaust file descriptors (`EMFILE`) or RAM. Tokio's `Semaphore` caps in-flight work cleanly using Rust's `Drop` semantics:

```rust
// Acquire BEFORE `listener.accept()` so the OS kernel TCP listen backlog
// absorbs bursts instead of accepting sockets you cannot yet service.
let permit = Arc::clone(&max_connections)
    .acquire_owned()
    .await
    .expect("semaphore never closed");

let (socket, _) = listener.accept().await?;

tokio::spawn(async move {
    let _permit = permit; // Automatically returned to semaphore on return, `?`, OR panic
    run_handler(socket).await;
});

```

---

### 8. Two-Channel Graceful Shutdown & Draining (`server.rs`, `main.rs`)

Production servers separate shutdown into two distinct phases on `Ctrl+C` (`tokio::signal::ctrl_c()`): **telling tasks to stop** and **waiting until every in-flight task
finishes cleanly**.

As shown above, **SIGNAL** notifies **SERVER**, which triggers **DROP** on the **BROADCAST CHANNEL** sender to notify every **HANDLER** simultaneously. Pairing that with
an unused `mpsc` channel handles task draining without keeping a giant `Vec<JoinHandle>` in memory:

1. **Broadcast channel (`shutdown_tx`):** Every handler holds a `shutdown_tx.subscribe()` receiver. Dropping `shutdown_tx` permanently closes the channel, waking every
   handler's `select!` branch at once (unlike `send(())`, dropping never fails if zero clients are connected).
2. **MPSC drop guard (`drain_tx` / `drain_rx`):** Every spawned task receives a clone of `drain_tx` and **never sends a single message on it**. When the server exits its
   accept loop, it drops its own `drain_tx` and awaits `drain_rx.recv().await`. That call stays pending until the _very last_ handler exits (or panics) and drops its
   clone—returning `None` the exact instant draining is complete.

```rust
let (shutdown_tx, _) = broadcast::channel::<()>(1);
let (drain_tx, mut drain_rx) = mpsc::channel::<()>(1);

// Per accepted client:
let mut shutdown_rx = shutdown_tx.subscribe();
let task_drain = drain_tx.clone();
tokio::spawn(async move {
    let _drain_guard = task_drain;
    // Run loop with `select!` listening to `shutdown_rx.recv()`
});

// When Ctrl+C fires and the accept loop exits:
drop(shutdown_tx);             // Phase 1: signal every active handler to wrap up
drop(drain_tx);                // Drop the server's own sender handle
let _ = drain_rx.recv().await; // Phase 2: resolves to `None` when all tasks exit

```

When multiple `tokio::select!` branches are ready at the same time, **`select!` picks one branch, runs its handler, and immediately drops the future objects of every
other branch**. Dropping the _future_ does **not** automatically drop the underlying _signal or data_—whether that event survives for the next loop iteration depends on
where its state lives, which is exactly what **cancellation safety** guarantees.

Look closely at the two timelines in the diagram above: each vertical line marks a `loop` iteration, and each horizontal box is a single `Future` instance. When a future
is created inside `select!` (like `rx.recv()`), its box ends—gets dropped—the moment _any_ branch wins, and a brand-new box starts on the next iteration. When a future is
created outside the loop and polled by mutable reference (like `&mut ctrl_c`), the exact same box pauses and resumes across iterations without ever being dropped.

---

### What Happens Step-by-Step When Two Branches Are Ready

Suppose your connection task loops over `tokio::select!` waiting on both a client command (`conn.read_frame()`) and a system notification (`shutdown_rx.recv()` or
`pubsub_rx.recv()`), and **both** become ready before the task is polled:

1. **Random start index (fairness):** By default, `tokio::select!` picks a pseudo-random branch to poll first on every entry so a busy client socket cannot permanently
   starve a channel (or vice versa).
2. **First `Poll::Ready` wins:** `select!` polls branches sequentially on the _same_ task. Suppose `conn.read_frame()` is polled first and returns
   `Poll::Ready(Ok(Some(frame)))`.
3. **Losing branch is dropped:** `select!` does not poll the losing branch this turn (or if it was polled on an earlier wake and returned `Pending`, it cancels it) and
   drops the losing future object before executing the winning branch's body.
4. **Next loop iteration catches the other event:** Once you finish handling the client frame, the `loop` re-enters `select!`. If the losing branch was
   **cancellation-safe**, its signal or message is still waiting—so it resolves immediately on this next turn.

---

### Does "Cancel Safe" Mean the Signal Is Retained?

**Yes—for the underlying resource.** Cancellation safety means **no message, byte, or wakeup is silently lost** if the future is dropped before returning `Poll::Ready`
and recreated on the next iteration.

The dividing line is simple: **where does the state live?**

| Operation                                                        | Where the state lives                               | Dropped future loses signal? | Why                                                                                                                                                                                                                                                                                                |
| ---------------------------------------------------------------- | --------------------------------------------------- | ---------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| **`mpsc::Receiver::recv()`** / **`broadcast::Receiver::recv()`** | Inside the channel's queue / ring buffer            | **No (retained)**            | The channel's read cursor only advances when `poll()` actually returns `Poll::Ready`. Dropping an uncompleted `recv()` future leaves the message (or the permanent `Closed` shutdown state) untouched at the head of the queue.                                                                    |
| **`conn.read_frame()`** (using `read_buf(&mut self.buf)`)        | Kernel TCP buffer + `self.read_buf` on `Connection` | **No (retained)**            | Any bytes not yet pulled from the kernel stay in the OS socket buffer; any bytes already pulled stay inside `self.read_buf`, which outlives the dropped future.                                                                                                                                    |
| **`Notify::notified()`** with **`notify_one()`**                 | Stored permit on `Notify`                           | **No (retained)**            | `Notify` holds a single permit. If a waiter is woken by `notify_one()` and dropped before winning `select!`, its `Drop` implementation passes the permit back (to another waiter or into `Notify`'s stored permit slot), though cancelling makes you lose your FIFO place in a multi-waiter queue. |
| **`Notify::notified()`** with **`notify_waiters()`**             | Only registered `Notified` instances                | **Can be missed!**           | `notify_waiters()` stores **no permit**. If it fires _while_ you are executing the winning branch's body (when no `Notified` future exists), the recreated `notified()` on the next loop iteration will never see it.                                                                              |
| **`AsyncReadExt::read_exact`** / **`AsyncWriteExt::write_all`**  | Internal offset counter inside the future itself    | **Yes (corrupted)**          | Dropping the future throws away its internal "already read/wrote _k_ bytes" counter while the socket has already advanced—desynchronizing your stream.                                                                                                                                             |

---

### Two Industry Patterns for Handling Priority & Non-Retained Signals

#### 1. Enforce priority with `biased;`

If a system shutdown signal **must** always win over a flood of incoming client commands when both are ready, add `biased;` at the top of `select!`:

```rust
loop {
    tokio::select! {
        biased; // Always polls top-to-bottom instead of random order

        _ = shutdown_rx.recv() => {
            // Checked first every iteration: beats a busy client socket
            break;
        }
        frame = conn.read_frame() => {
            // Only runs if shutdown has NOT fired
            handle(frame?).await?;
        }
    }
}

```

Use `biased;` deliberately: putting a high-traffic branch first will starve everything below it, whereas putting a rare terminal signal (like shutdown) first guarantees
immediate responsiveness without starvation.

#### 2. Keep a future alive across iterations (`tokio::pin!` + `&mut`)

If you ever need to `select!` on a future that shouldn't be reset or missed between iterations (like `tokio::signal::ctrl_c()`, a deadline `tokio::time::sleep(...)`, or a
`notify_waiters()` listener), construct and pin it **outside** the `loop` and poll `&mut fut` inside `select!`—matching the `&mut ctrl_c` timeline in the diagram above:

```rust
let shutdown = tokio::signal::ctrl_c();
tokio::pin!(shutdown);

loop {
    tokio::select! {
        _ = &mut shutdown => break, // Same future paused & resumed, never dropped
        res = conn.read_frame() => {
            // Handle client frame; even if Ctrl+C arrives mid-handler,
            // `shutdown` stays alive and resolves on the next loop turn.
        }
    }
}

```

For your Mini-Redis shutdown channel, dropping `broadcast::Sender` is even cleaner because a closed `broadcast` channel is **sticky**: once dropped, _every_ future call
to `shutdown_rx.recv()` resolves immediately, whether you pin it or recreate it on every loop turn.
