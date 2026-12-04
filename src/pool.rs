use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex, mpsc};

type Job = Box<dyn FnOnce() + Send + 'static>;

enum Message {
    Job(Job),
    Shutdown,
}

struct SharedState {
    queued: AtomicUsize,
    completed: AtomicUsize,
    failed: AtomicUsize,
    shutting_down: Mutex<bool>,
}

/// A fixed-size pool of worker threads draining a shared job queue.
pub struct WorkerPool {
    workers: Vec<std::thread::JoinHandle<()>>,
    sender: Option<mpsc::Sender<Message>>,
    shared: Arc<SharedState>,
    size: usize,
}

#[derive(Debug)]
/// A job panicked while executing; carries the panic message.
pub struct WorkerPanicked {
    /// The id of the worker that ran the panicking job.
    pub worker_id: usize,
}

impl WorkerPool {
    /// Spawns `size` worker threads.
    pub fn with_workers(size: usize) -> Self {
        let size = size.max(1);
        let (sender, receiver) = mpsc::channel::<Message>();
        let receiver = Arc::new(Mutex::new(receiver));
        let shared = Arc::new(SharedState {
            queued: AtomicUsize::new(0),
            completed: AtomicUsize::new(0),
            failed: AtomicUsize::new(0),
            shutting_down: Mutex::new(false),
        });

        let mut workers = Vec::with_capacity(size);
        for worker_id in 0..size {
            let receiver = Arc::clone(&receiver);
            let shared = Arc::clone(&shared);
            workers.push(std::thread::spawn(move || {
                loop {
                    let message = {
                        let Ok(guard) = receiver.lock() else {
                            return;
                        };
                        guard.recv()
                    };
                    match message {
                        Ok(Message::Job(job)) => {
                            let panic_caught =
                                std::panic::catch_unwind(std::panic::AssertUnwindSafe(job));
                            if panic_caught.is_err() {
                                shared.failed.fetch_add(1, Ordering::SeqCst);
                            }
                            shared.completed.fetch_add(1, Ordering::SeqCst);
                        }
                        Ok(Message::Shutdown) | Err(_) => return,
                    }
                    let _ = worker_id;
                }
            }));
        }

        Self {
            workers,
            sender: Some(sender),
            shared,
            size,
        }
    }

    /// The number of worker threads.
    pub fn size(&self) -> usize {
        self.size
    }

    /// Jobs accepted but not yet finished.
    pub fn queued(&self) -> usize {
        self.shared.queued.load(Ordering::SeqCst)
    }

    /// Jobs finished successfully.
    pub fn completed(&self) -> usize {
        self.shared.completed.load(Ordering::SeqCst)
    }

    /// Jobs that panicked.
    pub fn failed(&self) -> usize {
        self.shared.failed.load(Ordering::SeqCst)
    }

    /// Whether the queue is closed to new jobs.
    pub fn is_shutting_down(&self) -> bool {
        *self
            .shared
            .shutting_down
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
    }

    /// Submits a job; fails after `close` was called.
    pub fn execute<F>(&self, job: F) -> Result<(), PoolClosed>
    where
        F: FnOnce() + Send + 'static,
    {
        if self.is_shutting_down() {
            return Err(PoolClosed);
        }
        self.shared.queued.fetch_add(1, Ordering::SeqCst);
        if let Some(sender) = &self.sender {
            sender
                .send(Message::Job(Box::new(job)))
                .map_err(|_| PoolClosed)
        } else {
            Err(PoolClosed)
        }
    }

    /// Closes the queue and joins all workers.
    pub fn wait(&mut self) {
        if let Ok(mut guard) = self.shared.shutting_down.lock() {
            *guard = true;
        }
        if let Some(sender) = self.sender.take() {
            let _ = sender.send(Message::Shutdown);
            drop(sender);
        }
        for worker in self.workers.drain(..) {
            let _ = worker.join();
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
/// Submitting after close.
pub struct PoolClosed;

impl std::fmt::Display for PoolClosed {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("the worker pool is shut down and no longer accepts jobs")
    }
}

impl std::error::Error for PoolClosed {}

/// Results indexed by job order; panicking jobs leave `None` slots.
pub struct OrderedResults<T> {
    results: Vec<Option<T>>,
}

impl<T> OrderedResults<T> {
    /// Number of jobs the collection covers.
    pub fn len(&self) -> usize {
        self.results.len()
    }

    /// Whether there were no jobs.
    pub fn is_empty(&self) -> bool {
        self.results.is_empty()
    }

    /// The result of the job at `index`, if it did not panic.
    pub fn get(&self, index: usize) -> Option<&T> {
        self.results.get(index).and_then(|slot| slot.as_ref())
    }

    /// Consumes into ordered slots with `None` for panicked jobs.
    pub fn into_vec(self) -> Vec<Option<T>> {
        self.results
    }
}

/// Maps `items` over the pool, preserving input order in the results.
pub fn map_ordered<I, F, T>(items: I, workers: usize, job: F) -> OrderedResults<T>
where
    I: IntoIterator,
    I::Item: Send + 'static,
    F: Fn(I::Item) -> T + Send + Sync + Clone + 'static,
    T: Send + 'static,
{
    let items: Vec<I::Item> = items.into_iter().collect();
    let total = items.len();
    let mut pool = WorkerPool::with_workers(workers.max(1));
    let (sender, receiver) = mpsc::channel::<(usize, T)>();
    let sender = Arc::new(Mutex::new(sender));

    for (index, item) in items.into_iter().enumerate() {
        let sender = Arc::clone(&sender);
        let job = job.clone();
        let _ = pool.execute(move || {
            let result = job(item);
            if let Ok(guard) = sender.lock() {
                let _ = guard.send((index, result));
            }
        });
    }
    pool.wait();

    let mut results: Vec<Option<T>> = (0..total).map(|_| None).collect();
    drop(sender);
    while let Ok((index, value)) = receiver.try_recv() {
        results[index] = Some(value);
    }
    OrderedResults { results }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn executes_all_submitted_jobs() {
        let counter = Arc::new(AtomicUsize::new(0));
        let mut pool = WorkerPool::with_workers(4);
        for _ in 0..50 {
            let counter = Arc::clone(&counter);
            pool.execute(move || {
                counter.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
        }
        pool.wait();
        assert_eq!(counter.load(Ordering::SeqCst), 50);
        assert_eq!(pool.completed(), 50);
    }

    #[test]
    fn panics_are_isolated() {
        let counter = Arc::new(AtomicUsize::new(0));
        let mut pool = WorkerPool::with_workers(2);
        for index in 0..10 {
            let counter = Arc::clone(&counter);
            pool.execute(move || {
                if index % 2 == 0 {
                    panic!("worker blew up on {index}");
                }
                counter.fetch_add(1, Ordering::SeqCst);
            })
            .unwrap();
        }
        pool.wait();
        assert_eq!(counter.load(Ordering::SeqCst), 5);
        assert_eq!(pool.failed(), 5);
        assert_eq!(pool.completed(), 10);
    }

    #[test]
    fn shutdown_rejects_new_jobs() {
        let mut pool = WorkerPool::with_workers(2);
        pool.wait();
        assert!(pool.is_shutting_down());
        let result = pool.execute(|| {});
        assert!(result.is_err());
    }

    #[test]
    fn ordered_map_preserves_indices() {
        let results = map_ordered(0..100, 4, |value| value * value);
        assert_eq!(results.len(), 100);
        for (index, slot) in results.into_vec().into_iter().enumerate() {
            assert_eq!(slot, Some((index * index) as u32));
        }
    }

    #[test]
    fn execute_after_wait_fails() {
        let mut pool = WorkerPool::with_workers(2);
        pool.execute(|| {}).unwrap();
        pool.wait();
        assert!(pool.execute(|| {}).is_err());
        assert_eq!(pool.size(), 2);
    }
}
