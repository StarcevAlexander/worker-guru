# worker-guru

**Go errgroup-style bounded worker pool for Rust** — a fixed set of worker threads pulling jobs from a shared queue, with panic isolation, graceful shutdown, completion counters, ordered parallel mapping and `PoolClosed` rejections after shutdown. Zero dependencies.

For CPU-bound fan-out work in Rust — parallel file processing, batch jobs, throttled pipelines — where you want a fixed worker count instead of unbounded thread spawning.

## Install

```toml
[dependencies]
worker-guru = "0.1"
```

The crate has no dependencies.

## Usage

```rust
use worker_guru::{map_ordered, WorkerPool};
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::Arc;

let counter = Arc::new(AtomicUsize::new(0));
let mut pool = WorkerPool::with_workers(4);

for _ in 0..100 {
    let counter = Arc::clone(&counter);
    pool.execute(move || {
        counter.fetch_add(1, Ordering::SeqCst);
    })
    .unwrap();
}
pool.wait();

assert_eq!(counter.load(Ordering::SeqCst), 100);
assert_eq!(pool.completed(), 100);
```

Jobs are pulled by whichever worker is free, so the execution order is nondeterministic — the completion counter and queued/completed/failed counters tell you when everything landed.

## Panic isolation

A panicking job is caught by the pool: the worker survives, `failed()` counts it, and the rest of the queue keeps running.

## Ordered mapping

```rust
use worker_guru::map_ordered;

let squares = map_ordered(0..100, 4, |value| value * value);
assert_eq!(squares.get(9), Some(&(9 * 9)));
```

`map_ordered` fans the items out to the pool and reassembles the results by index, preserving the input order regardless of completion order.

## Shutdown

`wait()` sets the shutdown flag, sends a shutdown message to every worker, and joins them. Afterwards `execute` returns `Err(PoolClosed)` and `is_shutting_down()` reports `true`.

## What is verified

| Layer    | Fixture                              | Compared                          |
| -------- | ------------------------------------ | --------------------------------- |
| Dispatch | 50 jobs over 4 workers               | completion counter                |
| Panics   | alternating panic/ok jobs            | failed/completed split, worker survival |
| Shutdown | wait then execute                    | `PoolClosed` and the flag         |
| Ordered  | 100 indexed items over 4 workers     | order-preserving results          |

## Differences from Go errgroup

- **No context propagation.** Cancellation is via the pool's own shutdown flag.
- **No g.Go limit semantics.** `with_workers` fixes the worker count once at construction.

## License

MIT OR Apache-2.0

Independent implementation inspired by Go's errgroup pattern; not affiliated with the Go contributors.
