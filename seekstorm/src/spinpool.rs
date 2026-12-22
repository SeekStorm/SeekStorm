//! Low-latency fan-out/join of the per-shard searches of one query.
//!
//! A single, process-global pool of persistent worker threads (like `INDEX_RUNTIME`)
//! that busy-poll one request counter for a short window after the last query
//! and then park. While hot, dispatch and join cost a few cache-line transfers
//! (~0.5 µs for 14 shards) instead of ~13+ µs (Tokio spawn/join, hot) or several
//! 100 µs (Tokio, cold). The price is CPU time spent spinning, see
//! [`SpinConfig::spin_window`].
//!
//! * Task `0` runs inline on the calling thread, tasks `1..tasks` on workers
//!   `0..tasks-1`; workers not needed for a query are neither woken nor waited for.
//! * Callers are serialized by a FIFO ticket lock (no starvation); `run_bounded_n`
//!   refuses when too many callers are already queued.
//! * [`SpinGate`] adds the adaptive policy on top: it decides per query whether to
//!   use the pool or to leave the query to the Tokio path.
//!
//! ## Wake-up protocol (no lost wake-ups)
//! A worker about to park does (all SeqCst):
//!   `parked = true; idle += 1; if req == seen { park() }; idle -= 1; parked = false`
//! The caller does: `req = next`, then `if idle > 0 { for each involved worker with parked { unpark } }`.
//! Either the worker's re-check of `req` sees the new request, or the caller sees
//! `parked == true` (and `unpark` leaves a token if the worker isn't parked yet).
//!
//! `req` packs a counter (high 48 bits) and the number of tasks of the request
//! (low 16 bits), so a worker always sees a consistent pair and never touches the
//! job of a request it is not part of.

use std::cell::UnsafeCell;
use std::panic::{AssertUnwindSafe, catch_unwind, resume_unwind};
use std::sync::atomic::{
    AtomicBool, AtomicU32, AtomicU64, AtomicUsize,
    Ordering::{AcqRel, Acquire, Relaxed, Release, SeqCst},
};
use std::sync::{Arc, OnceLock};
use std::thread::{self, JoinHandle, Thread};
use std::time::{Duration, Instant};

/// Tuning knobs of the global spin pool, see [`set_spin_config`].
#[derive(Clone, Copy, Debug)]
pub struct SpinConfig {
    /// How long a worker keeps polling after its last job before it parks.
    ///
    /// Rule of thumb (Poisson arrivals at `rate` queries/s, window `w`, `n` workers):
    /// - a query finds the workers hot with probability `1 - exp(-rate * w)`;
    /// - spinning costs about `n * (1 - exp(-rate * w)) / rate` CPU time per query,
    ///   on top of the real work. At low rates that is roughly `n * w`.
    ///
    /// The window must also cover the latency of a query that starts cold (thread
    /// wake-up plus the work itself). Otherwise workers woken early for a query park
    /// again before it ends, and the pool never warms up. This is why a short window
    /// fails for bursts of queries with negligible work per shard: 14 shards, 0 µs work,
    /// bursts of 20 queries: 200 µs window = 122 µs per query (Tokio: 61 µs),
    /// 2 ms window = 29 µs, at the cost of many busy cores.
    ///
    /// Measured (14 shards, 200 µs work per shard, 500 queries/s): `0` = parks right
    /// after each job, ~25% lower latency than Tokio at Tokio's CPU cost; `200 µs` =
    /// ~40% lower at ~2x CPU; `2 ms` = ~60% lower at ~8 busy cores. Bursts and high
    /// rates are hot with even a short window, so large windows only pay off for
    /// sparse queries and a CPU budget to match.
    pub spin_window: Duration,
    /// After the pool queue was full for a sustained period (overload), all queries
    /// take the Tokio path for this long, so the spin workers can sleep instead of
    /// competing with Tokio for cores. Shorter = returns to the pool sooner after load
    /// drops, but probes the pool (and wakes its spinners) more often under load.
    pub contention_cooldown: Duration,
    /// At most this many queries may be running or waiting for the pool (including
    /// the new one). Further queries take the Tokio path. `1` = only if the pool is idle.
    pub queue_limit: usize,
    /// Number of physical CPU cores. If `None`, the number of physical CPU cores is detected automatically.
    /// On WSL or other Virtualized environments where physical CPU detection may be unreliable, this can be set manually.
    /// The number of worker threads to equals to the number of physical CPU cores minus one.
    pub physical_cores: Option<usize>,
}

impl Default for SpinConfig {
    fn default() -> Self {
        SpinConfig {
            spin_window: Duration::from_micros(200),
            contention_cooldown: Duration::from_millis(500),
            queue_limit: 3,
            physical_cores: None,
        }
    }
}

static SPIN_CONFIG: OnceLock<SpinConfig> = OnceLock::new();
static SPIN_GATE_STARTED: AtomicBool = AtomicBool::new(false);

/// Sets the configuration of the global spin pool used by indices with
/// `ParallelSearch::Adaptive`. Must be called before the first adaptive query
/// (the pool is created lazily then); returns `false` and changes nothing if
/// the pool has already been created or a configuration was already set.
pub fn set_spin_config(config: SpinConfig) -> bool {
    if SPIN_GATE_STARTED.load(SeqCst) {
        return false;
    }
    SPIN_CONFIG.set(config).is_ok()
}

/// Type-erased reference to the caller's closure. Only valid while `run_n` is
/// still waiting, which it guarantees by joining every involved worker before return.
#[derive(Clone, Copy)]
struct Job {
    data: *const (),
    call: unsafe fn(*const (), usize) -> usize,
}

/// Keeps hot, differently-written atomics on separate cache lines.
#[repr(align(128))]
struct Padded<T>(T);

/// Per-worker state, on its own cache lines.
#[repr(align(128))]
struct Slot {
    /// Set to the request value (`req`) the worker just finished.
    done: AtomicU64,
    result: AtomicUsize,
    panicked: AtomicBool,
    /// True while the worker is parked or about to park.
    parked: AtomicBool,
}

struct Shared {
    /// Request counter (high 48 bits) | tasks of the request (low 16 bits).
    /// Written only by the caller holding the ticket; every worker spins on it.
    req: Padded<AtomicU64>,
    /// Number of workers that are parked or about to park.
    idle: Padded<AtomicUsize>,
    shutdown: AtomicBool,
    /// Written by the caller strictly before `req` is published, read only by
    /// involved workers after they observed it; cleared after they are joined.
    job: UnsafeCell<Option<Job>>,
    threads: OnceLock<Vec<Thread>>,
    slots: Vec<Slot>,
}

// SAFETY: `job` access is ordered by the req/done protocol described above.
unsafe impl Sync for Shared {}
unsafe impl Send for Shared {}

/// Persistent spin-then-park worker threads, see the module documentation.
pub(crate) struct SpinPool {
    shared: Arc<Shared>,
    handles: Vec<JoinHandle<()>>,
    /// FIFO ticket lock: callers take `next_ticket`, run when `serving` reaches it.
    next_ticket: Padded<AtomicU64>,
    serving: Padded<AtomicU64>,
}

/// Passes the turn to the next ticket, also when the job panics.
struct TurnGuard<'a>(&'a AtomicU64);

impl Drop for TurnGuard<'_> {
    fn drop(&mut self) {
        self.0.fetch_add(1, Release);
    }
}

const TASKS_MASK: u64 = 0xFFFF;

impl SpinPool {
    pub(crate) fn new(workers: usize, spin_window: Duration) -> Self {
        let workers = workers.min(TASKS_MASK as usize - 1);
        let shared = Arc::new(Shared {
            req: Padded(AtomicU64::new(0)),
            idle: Padded(AtomicUsize::new(0)),
            shutdown: AtomicBool::new(false),
            job: UnsafeCell::new(None),
            threads: OnceLock::new(),
            slots: (0..workers)
                .map(|_| Slot {
                    done: AtomicU64::new(0),
                    result: AtomicUsize::new(0),
                    panicked: AtomicBool::new(false),
                    parked: AtomicBool::new(false),
                })
                .collect(),
        });

        let mut handles = Vec::with_capacity(workers);
        for k in 0..workers {
            let sh = shared.clone();
            handles.push(
                thread::Builder::new()
                    .name(format!("seekstorm-spin-{k}"))
                    .spawn(move || worker_main(sh, k, spin_window))
                    .expect("failed to spawn spin worker"),
            );
        }
        // Only callers read `threads`, and only after new() returned.
        let _ = shared
            .threads
            .set(handles.iter().map(|h| h.thread().clone()).collect());

        SpinPool {
            shared,
            handles,
            next_ticket: Padded(AtomicU64::new(0)),
            serving: Padded(AtomicU64::new(0)),
        }
    }

    /// Number of worker threads.
    pub(crate) fn workers(&self) -> usize {
        self.shared.slots.len()
    }

    /// Largest number of tasks one `run_n` can execute in parallel (workers + the caller).
    pub(crate) fn max_tasks(&self) -> usize {
        self.workers() + 1
    }

    /// Number of callers currently running or waiting for the pool.
    #[cfg(test)]
    pub(crate) fn queue_len(&self) -> usize {
        let t = self.next_ticket.0.load(Relaxed);
        let s = self.serving.0.load(Relaxed);
        t.wrapping_sub(s) as usize
    }

    fn wait_turn(&self, ticket: u64) {
        let mut n = 0u32;
        while self.serving.0.load(Acquire) != ticket {
            n += 1;
            if n < 1_000 {
                std::hint::spin_loop();
            } else {
                thread::yield_now();
            }
        }
    }

    /// Runs `f(0)` on the calling thread and `f(1..tasks)` on workers, returns the sum
    /// of all results. Blocks (spinning) until all are done. If other callers are
    /// running or waiting, waits for its turn (FIFO). `tasks` must be `1..=max_tasks()`.
    #[cfg(test)]
    pub(crate) fn run_n<F>(&self, tasks: usize, f: F) -> usize
    where
        F: Fn(usize) -> usize + Sync,
    {
        let ticket = self.next_ticket.0.fetch_add(1, AcqRel);
        self.wait_turn(ticket);
        let _turn = TurnGuard(&self.serving.0);
        self.run_locked(tasks, f)
    }

    /// Like `run_n`, but returns `None` immediately (without running `f`) if
    /// `max_queue` or more callers are already running or waiting (including this
    /// one), or if `tasks` exceeds `max_tasks()`.
    pub(crate) fn run_bounded_n<F>(&self, max_queue: usize, tasks: usize, f: F) -> Option<usize>
    where
        F: Fn(usize) -> usize + Sync,
    {
        if tasks == 0 || tasks > self.max_tasks() {
            return None;
        }
        let ticket = loop {
            let t = self.next_ticket.0.load(Relaxed);
            let s = self.serving.0.load(Acquire);
            if t.wrapping_sub(s) >= max_queue as u64 {
                return None;
            }
            if self
                .next_ticket
                .0
                .compare_exchange_weak(t, t + 1, AcqRel, Relaxed)
                .is_ok()
            {
                break t;
            }
        };
        self.wait_turn(ticket);
        let _turn = TurnGuard(&self.serving.0);
        Some(self.run_locked(tasks, f))
    }

    /// Must be called while holding the current ticket (see `TurnGuard`).
    fn run_locked<F>(&self, tasks: usize, f: F) -> usize
    where
        F: Fn(usize) -> usize + Sync,
    {
        unsafe fn trampoline<F: Fn(usize) -> usize>(data: *const (), i: usize) -> usize {
            // SAFETY: `data` points to the `F` on the caller's stack, alive until run_locked returns.
            let f = unsafe { &*(data as *const F) };
            f(i)
        }

        let sh = &*self.shared;
        let involved = tasks - 1; // workers 0..involved take part
        let data: *const F = &f;
        let job = Job {
            data: data.cast::<()>(),
            call: trampoline::<F>,
        };

        // SAFETY: all involved workers of the previous request were joined; other workers
        // never read `job`. Involved workers read it only after observing `req` below.
        unsafe { *sh.job.get() = Some(job) };
        for slot in &sh.slots[..involved] {
            slot.panicked.store(false, Relaxed);
        }
        // single writer (ticket holder), so a plain load + store is enough
        let want = (((sh.req.0.load(Relaxed) >> 16) + 1) << 16) | tasks as u64;
        sh.req.0.store(want, SeqCst);

        // wake parked involved workers (no syscall at all if everyone is hot)
        if involved > 0
            && sh.idle.0.load(SeqCst) > 0
            && let Some(threads) = sh.threads.get()
        {
            for (slot, thread) in sh.slots[..involved].iter().zip(threads) {
                if slot.parked.load(SeqCst) {
                    thread.unpark();
                }
            }
        }

        // inline task; must not unwind before the workers are joined (they borrow `f`)
        let inline = catch_unwind(AssertUnwindSafe(|| f(0)));

        // join
        let mut total = 0usize;
        let mut worker_panicked = false;
        for slot in &sh.slots[..involved] {
            let mut n = 0u32;
            while slot.done.load(Acquire) != want {
                n += 1;
                if n < 2_000 {
                    std::hint::spin_loop();
                } else {
                    // oversubscribed (e.g. 1-core container): don't starve the worker
                    thread::yield_now();
                }
            }
            total += slot.result.load(Relaxed);
            worker_panicked |= slot.panicked.load(Relaxed);
        }
        unsafe { *sh.job.get() = None };

        match inline {
            Ok(v) if !worker_panicked => v + total,
            Ok(_) => panic!("SpinPool worker task panicked"),
            Err(p) => resume_unwind(p),
        }
    }
}

fn worker_main(sh: Arc<Shared>, k: usize, spin_window: Duration) {
    let slot = &sh.slots[k];
    let mut seen = 0u64;
    loop {
        // spin phase, then park
        let mut start = Instant::now();
        let mut n = 0u32;
        let r = loop {
            let r = sh.req.0.load(SeqCst);
            if r != seen {
                break r;
            }
            n = n.wrapping_add(1);
            if n & 63 != 0 {
                std::hint::spin_loop();
                continue;
            }
            if sh.shutdown.load(Relaxed) {
                return;
            }
            if start.elapsed() >= spin_window {
                slot.parked.store(true, SeqCst);
                sh.idle.0.fetch_add(1, SeqCst);
                if sh.req.0.load(SeqCst) == seen && !sh.shutdown.load(SeqCst) {
                    thread::park(); // woken by run_locked or drop
                }
                sh.idle.0.fetch_sub(1, SeqCst);
                slot.parked.store(false, SeqCst);
                start = Instant::now();
            }
        };
        seen = r;

        if k + 1 >= (r & TASKS_MASK) as usize {
            continue; // not part of this request: don't touch the job, don't ack
        }

        // SAFETY: `job` was written before `req` was published, we observed it with SeqCst,
        // and the caller does not clear or replace it before our `done` store below.
        let job = unsafe { (*sh.job.get()).expect("job must be set before req is published") };
        match catch_unwind(AssertUnwindSafe(|| unsafe { (job.call)(job.data, k + 1) })) {
            Ok(v) => slot.result.store(v, Relaxed),
            Err(_) => {
                slot.panicked.store(true, Relaxed);
                slot.result.store(0, Relaxed);
            }
        }
        slot.done.store(r, Release);
    }
}

impl Drop for SpinPool {
    fn drop(&mut self) {
        self.shared.shutdown.store(true, SeqCst);
        if let Some(ts) = self.shared.threads.get() {
            for t in ts {
                t.unpark();
            }
        }
        for h in self.handles.drain(..) {
            let _ = h.join();
        }
    }
}

// ---------------------------------------------------------------------------
// adaptive policy
// ---------------------------------------------------------------------------

/// Fixed-point scale of the refusal rate (65536 = 100% of recent queries refused).
const RATE_ONE: u32 = 1 << 16;
/// The refusal rate is an exponential moving average over roughly the last 2^6 = 64 queries.
const RATE_SHIFT: u32 = 6;
/// The cooldown starts when more than this share (25%) of recent queries were refused by
/// the pool queue. A single refusal, or the occasional one caused by random bursts at
/// moderate load, must not push all traffic to Tokio.
const RATE_TRIGGER: u32 = RATE_ONE / 4;

/// Moves the moving average one step towards 100% (query refused) or 0% (admitted).
fn update_refusal_rate(old: u32, refused: bool) -> u32 {
    let target = if refused { RATE_ONE as i64 } else { 0 };
    (old as i64 + ((target - old as i64) >> RATE_SHIFT)) as u32
}

/// The spin pool plus the adaptive policy deciding, per query, whether to use it.
///
/// While queries arrive one at a time (or briefly overlap, FIFO) they run on the pool;
/// when the pool queue is full for a sustained period, all queries go to Tokio for
/// [`SpinConfig::contention_cooldown`], which lets the spin workers sleep instead of
/// competing with Tokio for cores.
pub(crate) struct SpinGate {
    pool: SpinPool,
    epoch: Instant,
    /// Skip the pool until this time (ns since `epoch`).
    tokio_until_ns: AtomicU64,
    /// Moving average of how many recent queries the pool queue refused.
    refusal_rate: AtomicU32,
    cooldown_ns: u64,
    queue_limit: usize,
}

impl SpinGate {
    pub(crate) fn new(config: SpinConfig, workers: usize) -> Self {
        SpinGate {
            pool: SpinPool::new(workers, config.spin_window),
            epoch: Instant::now(),
            tokio_until_ns: AtomicU64::new(0),
            refusal_rate: AtomicU32::new(0),
            cooldown_ns: config.contention_cooldown.as_nanos() as u64,
            queue_limit: config.queue_limit,
        }
    }

    /// The global gate: configuration from [`set_spin_config`] (or the default),
    /// one worker per physical core except the calling thread.
    pub(crate) fn from_global_config() -> Self {
        SPIN_GATE_STARTED.store(true, SeqCst);
        let config = SPIN_CONFIG.get().copied().unwrap_or_default();
        if let Some(physical_cores) = config.physical_cores {
            SpinGate::new(config, physical_cores.saturating_sub(1))
        } else {
            SpinGate::new(config, num_cpus::get_physical().saturating_sub(1))
        }
    }

    /// Runs `f(0..tasks)` on the pool and returns the sum of the results, or `None`
    /// (without running anything) if this query should take the Tokio path instead:
    /// cooldown after overload, pool queue full, or more tasks than the pool can run in parallel.
    pub(crate) fn run_adaptive<F>(&self, tasks: usize, f: F) -> Option<usize>
    where
        F: Fn(usize) -> usize + Sync,
    {
        if tasks > self.pool.max_tasks() {
            return None;
        }
        let now = self.epoch.elapsed().as_nanos() as u64;
        if now < self.tokio_until_ns.load(Relaxed) {
            return None; // cooldown after overload: leave the pool alone so its workers sleep
        }
        let r = self.pool.run_bounded_n(self.queue_limit, tasks, f);
        // Approximate on purpose (racy read-modify-write): it is only a load signal.
        let refused = r.is_none();
        let rate = update_refusal_rate(self.refusal_rate.load(Relaxed), refused);
        if refused && rate > RATE_TRIGGER {
            // sustained overload: let the spin workers sleep for a while
            self.tokio_until_ns.store(now + self.cooldown_ns, Relaxed);
            self.refusal_rate.store(0, Relaxed);
        } else {
            self.refusal_rate.store(rate, Relaxed);
        }
        r
    }

    #[cfg(test)]
    pub(crate) fn pool(&self) -> &SpinPool {
        &self.pool
    }

    /// Forgets the load history (cooldown, refusal rate); for tests sharing the global gate.
    #[cfg(test)]
    #[allow(dead_code)]
    pub(crate) fn reset_policy(&self) {
        self.tokio_until_ns.store(0, Relaxed);
        self.refusal_rate.store(0, Relaxed);
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::AtomicUsize;

    fn pool(workers: usize, us: u64) -> SpinPool {
        SpinPool::new(workers, Duration::from_micros(us))
    }

    #[test]
    fn sums_all_tasks() {
        for workers in [0, 1, 2, 5, 13] {
            let p = pool(workers, 100);
            let expected: usize = (0..=workers).map(|i| i + 1).sum();
            for _ in 0..500 {
                assert_eq!(p.run_n(workers + 1, |i| i + 1), expected);
            }
        }
    }

    #[test]
    fn partial_tasks_touch_only_involved_workers() {
        let p = pool(6, 50);
        let counts: Vec<AtomicUsize> = (0..7).map(|_| AtomicUsize::new(0)).collect();
        // alternate request sizes, with pauses so some workers are parked in between
        for round in 0..60usize {
            let tasks = 1 + round % 7;
            let sum = p.run_n(tasks, |i| {
                counts[i].fetch_add(1, Relaxed);
                i + 1
            });
            assert_eq!(sum, (1..=tasks).sum::<usize>());
            if round % 10 == 0 {
                thread::sleep(Duration::from_millis(2));
            }
        }
        // task i ran once for every round with tasks > i
        for (i, c) in counts.iter().enumerate() {
            let expected = (0..60usize).filter(|r| 1 + r % 7 > i).count();
            assert_eq!(c.load(Relaxed), expected, "task {i}");
        }
    }

    #[test]
    fn cold_start_wakes_everyone() {
        let p = pool(13, 20);
        let expected: usize = (0..14).sum();
        for _ in 0..20 {
            thread::sleep(Duration::from_millis(3));
            assert_eq!(p.run_n(14, |i| i), expected);
        }
    }

    #[test]
    fn too_many_tasks_are_refused() {
        let p = pool(3, 50);
        assert_eq!(p.max_tasks(), 4);
        assert_eq!(p.run_bounded_n(3, 5, |_| 1), None);
        assert_eq!(p.run_bounded_n(3, 0, |_| 1), None);
        assert_eq!(p.run_bounded_n(3, 4, |_| 1), Some(4));
    }

    #[test]
    fn run_bounded_refuses_when_queue_is_full() {
        let p = Arc::new(pool(3, 100));
        let p2 = p.clone();
        let busy = thread::spawn(move || {
            p2.run_n(4, |i| {
                if i == 0 {
                    thread::sleep(Duration::from_millis(100));
                }
                1
            })
        });
        thread::sleep(Duration::from_millis(30));
        assert_eq!(p.queue_len(), 1);
        assert_eq!(p.run_bounded_n(1, 4, |_| 1), None); // only if idle: refused
        assert_eq!(p.run_bounded_n(2, 4, |_| 1), Some(4)); // may wait one turn: admitted
        assert_eq!(busy.join().unwrap(), 4);
        assert_eq!(p.queue_len(), 0);
        assert_eq!(p.run_bounded_n(1, 4, |_| 1), Some(4));
    }

    #[test]
    fn concurrent_callers_with_mixed_sizes_fifo() {
        let p = Arc::new(pool(5, 100));
        let hs: Vec<_> = (0..6)
            .map(|c| {
                let p = p.clone();
                thread::spawn(move || {
                    let mut worst = Duration::ZERO;
                    for n in 0..300usize {
                        let tasks = 1 + (n + c) % 6;
                        let t = Instant::now();
                        assert_eq!(p.run_n(tasks, |i| i + 1), (1..=tasks).sum::<usize>());
                        worst = worst.max(t.elapsed());
                    }
                    worst
                })
            })
            .collect();
        for h in hs {
            let worst = h.join().unwrap();
            assert!(worst < Duration::from_secs(2), "worst wait {worst:?}");
        }
    }

    #[test]
    fn worker_panic_is_propagated_not_hung() {
        let p = pool(3, 50);
        let r = catch_unwind(AssertUnwindSafe(|| {
            p.run_n(4, |i| if i == 2 { panic!("boom") } else { 1 })
        }));
        assert!(r.is_err());
        // pool still usable afterwards (the ticket was passed on)
        assert_eq!(p.run_n(4, |_| 1), 4);
        assert_eq!(p.queue_len(), 0);
    }

    #[test]
    fn drop_joins_threads() {
        let p = pool(4, 50);
        assert_eq!(p.run_n(5, |_| 1), 5);
        drop(p);
    }

    #[test]
    fn refusal_rate_ignores_isolated_refusals_but_trips_on_overload() {
        // one refusal after a calm period stays far below the trigger
        assert!(update_refusal_rate(0, true) < RATE_TRIGGER);
        // ~8% refusals (moderate random bursts) never reach it
        let mut r = 0u32;
        let mut max = 0u32;
        for i in 0..10_000 {
            r = update_refusal_rate(r, i % 12 == 0);
            max = max.max(r);
        }
        assert!(max < RATE_TRIGGER, "max {max}");
        // sustained overload (every other query refused) does
        let mut r = 0u32;
        let mut tripped = false;
        for i in 0..200 {
            r = update_refusal_rate(r, i % 2 == 0);
            tripped |= r > RATE_TRIGGER;
        }
        assert!(tripped);
        // decays back to zero
        for _ in 0..2_000 {
            r = update_refusal_rate(r, false);
        }
        assert_eq!(r, 0);
    }

    #[test]
    fn gate_uses_pool_sequentially_and_refuses_too_many_tasks() {
        let g = SpinGate::new(SpinConfig::default(), 3);
        for _ in 0..100 {
            assert_eq!(g.run_adaptive(4, |_| 1), Some(4));
        }
        assert_eq!(g.run_adaptive(5, |_| 1), None);
        assert_eq!(g.pool().queue_len(), 0);
    }

    #[test]
    fn gate_cooldown_after_sustained_overload() {
        let cfg = SpinConfig {
            queue_limit: 1,
            contention_cooldown: Duration::from_millis(200),
            ..SpinConfig::default()
        };
        let g = Arc::new(SpinGate::new(cfg, 3));
        let g2 = g.clone();
        let busy = thread::spawn(move || {
            g2.run_adaptive(4, |i| {
                if i == 0 {
                    thread::sleep(Duration::from_millis(150));
                }
                1
            })
        });
        thread::sleep(Duration::from_millis(20));
        // the pool is busy and the queue limit is 1: every query is refused until the
        // refusal rate trips the cooldown; afterwards the pool is skipped altogether
        let mut refused = 0;
        for _ in 0..100 {
            if g.run_adaptive(4, |_| 1).is_none() {
                refused += 1;
            }
        }
        assert_eq!(refused, 100);
        assert!(g.tokio_until_ns.load(Relaxed) > 0);
        assert_eq!(busy.join().unwrap(), Some(4));
        // still in cooldown: the (now idle) pool is not used
        assert_eq!(g.run_adaptive(4, |_| 1), None);
        thread::sleep(Duration::from_millis(250));
        assert_eq!(g.run_adaptive(4, |_| 1), Some(4));
    }
}
