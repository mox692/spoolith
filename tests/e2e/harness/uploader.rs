//! Stands in for a program that uploads records in batches. It has its own thread and runtime,
//! and sleeps instead of using a network.

use std::time::Duration;

use spoolith::{
    Event, ReaderKind, ReaderOptions, RingHandle, StartAt, SubscribeOptions, Subscription,
    Visibility,
};
use tokio::sync::oneshot;
use tokio::time::{Instant, sleep, timeout_at};

use super::checker::Checker;
use super::watchdog::Scenario;
use super::{Rng, runtime};

/// The name of its reader.
pub const UPLOADER: &str = "uploader";

/// How long an upload takes.
#[derive(Clone, Copy, Debug)]
pub enum Delay {
    Fixed(Duration),
    /// Up to this long.
    Random(Duration),
    /// No time at all, but each `every`th upload takes this long.
    Stops {
        every: u64,
        stop: Duration,
    },
}

#[derive(Clone, Copy, Debug)]
pub struct Uploader {
    pub visibility: Visibility,
    /// Uploads once the payloads add up to this,
    pub max_bytes: usize,
    /// or this long after the first one came. Without it, what does not add up to `max_bytes`
    /// waits for the end.
    pub linger: Option<Duration>,
    pub delay: Delay,
    pub max_batch_bytes: usize,
    pub capacity: usize,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct Uploads {
    pub uploads: u64,
    pub batches: u64,
    /// Batches after which the reader was behind the memory window, so it read from disk.
    pub cold: u64,
    /// Batches after which it was not, so it read from memory.
    pub hot: u64,
    /// Batches that were not durable yet.
    pub not_durable: u64,
    /// Uploads that did not wait for more any longer.
    pub lingered: u64,
    /// Uploads after the last event, so the last one if there is any.
    pub at_end: u64,
}

struct State<'a> {
    ctx: &'a Scenario,
    uploader: Uploader,
    sub: Subscription,
    rng: Rng,
    /// Received but not uploaded: the size, the end, and when to upload it at the latest.
    pending: Option<(usize, u64, Option<Instant>)>,
    stats: Uploads,
}

impl Uploader {
    /// Receives everything until the ring shuts down, uploading and committing in between. Pass
    /// this to `write_and_consume`. The caller finishes the checker, which needs what was written.
    pub fn run(
        self,
        ctx: &Scenario,
        mut checker: Checker,
        handle: RingHandle,
        subscribed: oneshot::Sender<()>,
    ) -> (Checker, Uploads) {
        runtime().block_on(async {
            let monitor = handle.monitor();
            let sub = handle
                .subscribe(SubscribeOptions {
                    reader: ReaderOptions {
                        kind: ReaderKind::Blocking,
                        visibility: self.visibility,
                        start: StartAt::Committed,
                        name: Some(UPLOADER.into()),
                        ..Default::default()
                    },
                    max_batch_bytes: self.max_batch_bytes,
                    capacity: self.capacity,
                    ..Default::default()
                })
                .await
                .unwrap();
            subscribed.send(()).unwrap();
            let mut state = State {
                ctx,
                uploader: self,
                sub,
                rng: Rng::new(ctx.seed),
                pending: None,
                stats: Uploads::default(),
            };
            while let Some(event) = state.next().await {
                let Event::Data(batch) = event else {
                    panic!("unexpected {event:?}");
                };
                let (end, durable) = (batch.end_pos(), monitor.durable_pos());
                if end > durable {
                    // a durable reader only gets what was durable before it was sent
                    assert_eq!(
                        self.visibility,
                        Visibility::Written,
                        "got {end}, but only {durable} is durable"
                    );
                    state.stats.not_durable += 1;
                }
                // both only grow, so reading mem_low before and after shows on which side the
                // reader really was. It counts as neither if it is not clear
                let before = monitor.mem_low();
                let readers = monitor.readers();
                let reader = readers.iter().find(|r| r.name == UPLOADER).unwrap();
                state.stats.cold += u64::from(reader.pos < before);
                state.stats.hot += u64::from(reader.pos >= monitor.mem_low());
                state.stats.batches += 1;

                let mut bytes = 0;
                for r in batch.records() {
                    checker.record(&r).unwrap();
                    bytes += r.data.len();
                }
                ctx.step();
                state.add(bytes, end).await;
            }
            // nothing more comes, so there is no need to wait for more
            state.stats.at_end = u64::from(state.pending.is_some());
            state.upload().await;
            (checker, state.stats)
        })
    }
}

impl State<'_> {
    /// The next event. Uploads when it is time to while waiting.
    async fn next(&mut self) -> Option<Event> {
        if let Some((_, _, Some(deadline))) = self.pending {
            // `timeout_at` alone never times out while there is always something to receive
            if Instant::now() < deadline
                && let Ok(event) = timeout_at(deadline, self.sub.recv()).await
            {
                return event;
            }
            self.stats.lingered += 1;
            self.upload().await;
        }
        self.sub.recv().await
    }

    async fn add(&mut self, bytes: usize, end: u64) {
        let deadline = self.uploader.linger.map(|l| Instant::now() + l);
        let (sum, _, deadline) = self.pending.unwrap_or((0, 0, deadline));
        self.pending = Some((sum + bytes, end, deadline));
        if sum + bytes >= self.uploader.max_bytes {
            self.upload().await;
        }
    }

    async fn upload(&mut self) {
        let Some((_, end, _)) = self.pending.take() else {
            return;
        };
        sleep(match self.uploader.delay {
            Delay::Fixed(delay) => delay,
            Delay::Random(max) => {
                Duration::from_micros(self.rng.range(0, max.as_micros() as usize) as u64)
            }
            Delay::Stops { every, stop } if self.stats.uploads % every == every - 1 => stop,
            Delay::Stops { .. } => Duration::ZERO,
        })
        .await;
        // only now: after a crash, what was not uploaded must come again
        self.sub.commit(end);
        self.stats.uploads += 1;
        self.ctx.step();
    }
}
