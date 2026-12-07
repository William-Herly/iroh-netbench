//! Receiver-owned timing for continuous throughput phases.

use std::{
    sync::{
        Arc, OnceLock,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::{
    sync::watch,
    task::JoinSet,
    time::{Instant, MissedTickBehavior},
};

use crate::{
    Error, NetBenchReceiveStream, NetBenchSendStream, Result, config::THROUGHPUT_SAMPLE_INTERVAL,
};

pub(crate) const SETUP_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const MIN_CLEANUP_TIMEOUT: Duration = Duration::from_secs(5);
pub(crate) const MAX_CLEANUP_TIMEOUT: Duration = Duration::from_secs(15);
pub(crate) const DOWNLOAD_SEND_GRACE: Duration = SETUP_TIMEOUT;
const DOWNLOAD_COMPLETION_MARGIN: Duration = Duration::from_secs(1);

pub(crate) fn cleanup_timeout(loaded_rtt_max: Duration) -> Duration {
    loaded_rtt_max
        .saturating_mul(4)
        .clamp(MIN_CLEANUP_TIMEOUT, MAX_CLEANUP_TIMEOUT)
}

pub(crate) fn download_cleanup_timeout(loaded_rtt_max: Duration) -> Duration {
    // The receiver starts on first payload, after the sender starts its budget.
    // Leave time for the reliable terminal response even if StopTest is delayed.
    cleanup_timeout(loaded_rtt_max).max(DOWNLOAD_SEND_GRACE + DOWNLOAD_COMPLETION_MARGIN)
}

#[derive(Clone, Copy)]
pub(crate) struct Window {
    pub(crate) warmup: Duration,
    pub(crate) measurement: Duration,
}

impl Window {
    pub(crate) fn total(self) -> Duration {
        self.warmup + self.measurement
    }
}

pub(crate) enum Observation {
    Started,
    Sample { elapsed: Duration, bytes: u64 },
}

#[derive(Default)]
struct Progress {
    first_payload: OnceLock<Instant>,
    measured_bytes: AtomicU64,
}

impl Progress {
    fn record(
        &self,
        bytes: usize,
        now: Instant,
        window: Window,
        started: &watch::Sender<Option<Instant>>,
    ) -> Instant {
        let first = *self.first_payload.get_or_init(|| {
            started.send_replace(Some(now));
            now
        });
        if now >= first + window.warmup && now < first + window.total() {
            self.measured_bytes
                .fetch_add(bytes as u64, Ordering::Relaxed);
        }
        first
    }
}

pub(crate) trait Observer {
    fn observe(&mut self, observation: Observation) -> impl Future<Output = Result<()>> + Send;
}

impl<F: FnMut(Observation) + Send> Observer for F {
    async fn observe(&mut self, observation: Observation) -> Result<()> {
        self(observation);
        Ok(())
    }
}

pub(crate) async fn receive(
    streams: Vec<Box<dyn NetBenchReceiveStream>>,
    window: Window,
    mut observer: impl Observer + Send,
) -> Result<u64> {
    let state = Arc::new(Progress::default());
    let (started, mut first) = watch::channel(None);
    let mut tasks = JoinSet::new();

    for stream in streams {
        tasks.spawn(read_stream(
            stream,
            window,
            state.clone(),
            started.clone(),
            first.clone(),
        ));
    }
    drop(started);

    let first_payload = tokio::time::timeout(SETUP_TIMEOUT, wait_for_payload(&mut first))
        .await
        .map_err(|_| Error::Timeout {
            stage: "first throughput payload",
        })??;
    let measurement_start = first_payload + window.warmup;
    let deadline = measurement_start + window.measurement;

    tokio::select! {
        biased;
        () = tokio::time::sleep_until(measurement_start) => {}
        result = tasks.join_next() => {
            return Err(result.expect("throughput readers").map_err(Error::network)?.err().unwrap_or(Error::FlowStopped));
        }
    }
    observer.observe(Observation::Started).await?;

    let mut ticker = tokio::time::interval_at(
        measurement_start + THROUGHPUT_SAMPLE_INTERVAL,
        THROUGHPUT_SAMPLE_INTERVAL,
    );
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    while !tasks.is_empty() {
        tokio::select! {
            biased;
            result = tasks.join_next() => {
                result.expect("throughput readers").map_err(Error::network)??;
            }
            _ = ticker.tick(), if Instant::now() < deadline => {
                let now = Instant::now();
                if now < deadline {
                    observer.observe(Observation::Sample {
                        elapsed: now - measurement_start,
                        bytes: state.measured_bytes.load(Ordering::Relaxed),
                    }).await?;
                }
            }
        }
    }
    Ok(state.measured_bytes.load(Ordering::Relaxed))
}

async fn wait_for_payload(first: &mut watch::Receiver<Option<Instant>>) -> Result<Instant> {
    first
        .wait_for(Option::is_some)
        .await
        .map(|started| started.expect("ready throughput window"))
        .map_err(|_| Error::FlowStopped)
}

async fn read_stream(
    mut stream: Box<dyn NetBenchReceiveStream>,
    window: Window,
    state: Arc<Progress>,
    started: watch::Sender<Option<Instant>>,
    mut first: watch::Receiver<Option<Instant>>,
) -> Result<()> {
    let mut buffer = vec![0_u8; 64 * 1024];
    let first_payload = tokio::select! {
        start = wait_for_payload(&mut first) => start?,
        result = stream.read(&mut buffer) => {
            match result? {
                0 => return Err(Error::FlowStopped),
                bytes => state.record(bytes, Instant::now(), window, &started),
            }
        }
    };

    let measurement_start = first_payload + window.warmup;
    let deadline = measurement_start + window.measurement;
    while Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, stream.read(&mut buffer)).await {
            Ok(Ok(0) | Err(Error::FlowStopped)) if Instant::now() < deadline => {
                return Err(Error::FlowStopped);
            }
            Ok(Ok(0) | Err(Error::FlowStopped)) | Err(_) => break,
            Ok(Ok(bytes)) => {
                let now = Instant::now();
                if now >= measurement_start && now < deadline {
                    state
                        .measured_bytes
                        .fetch_add(bytes as u64, Ordering::Relaxed);
                }
            }
            Ok(Err(error)) => return Err(error),
        }
    }
    stream.cancel();
    Ok(())
}

pub(crate) async fn send(
    streams: Vec<Box<dyn NetBenchSendStream>>,
    deadline: Instant,
    chunk_size: usize,
    stop: Option<watch::Receiver<bool>>,
) -> Result<()> {
    let chunk = Arc::new(vec![0xA5; chunk_size]);
    let mut tasks = JoinSet::new();

    for mut stream in streams {
        let chunk = chunk.clone();
        let stop = stop.clone();
        tasks.spawn(async move {
            let writing = write_until_deadline(stream.as_mut(), &chunk, deadline);
            let result = if let Some(mut stop) = stop {
                tokio::select! {
                    biased;
                    _ = stop.wait_for(|stopped| *stopped) => Ok(()),
                    result = writing => result,
                }
            } else {
                writing.await
            };
            stream.cancel();
            result
        });
    }
    while let Some(result) = tasks.join_next().await {
        result.map_err(Error::network)??;
    }
    Ok(())
}

async fn write_until_deadline(
    stream: &mut dyn NetBenchSendStream,
    chunk: &[u8],
    deadline: Instant,
) -> Result<()> {
    while Instant::now() < deadline {
        match tokio::time::timeout_at(deadline, stream.write(chunk)).await {
            Ok(Ok(_)) => {}
            Ok(Err(Error::FlowStopped)) | Err(_) => break,
            Ok(Err(error)) => return Err(error),
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::{collections::VecDeque, sync::atomic::AtomicBool};

    use super::*;

    #[test]
    fn cleanup_timeout_follows_loaded_rtt_with_a_floor_and_ceiling() {
        for (loaded_rtt, expected) in [
            (Duration::ZERO, Duration::from_secs(5)),
            (Duration::from_millis(100), Duration::from_secs(5)),
            (Duration::from_millis(1650), Duration::from_millis(6600)),
            (Duration::from_secs(4), Duration::from_secs(15)),
            (Duration::MAX, Duration::from_secs(15)),
        ] {
            assert_eq!(cleanup_timeout(loaded_rtt), expected);
        }
    }

    #[test]
    fn download_cleanup_leaves_room_for_the_sender_fallback_and_reply() {
        assert_eq!(
            download_cleanup_timeout(Duration::from_millis(100)),
            DOWNLOAD_SEND_GRACE + Duration::from_secs(1)
        );
        assert_eq!(
            download_cleanup_timeout(Duration::from_secs(4)),
            MAX_CLEANUP_TIMEOUT
        );
    }

    struct ScriptedStream {
        reads: VecDeque<(Instant, usize)>,
        stopped: Arc<AtomicBool>,
    }

    #[async_trait::async_trait]
    impl NetBenchReceiveStream for ScriptedStream {
        async fn read(&mut self, _buffer: &mut [u8]) -> Result<usize> {
            let Some(&(at, bytes)) = self.reads.front() else {
                return std::future::pending().await;
            };
            tokio::time::sleep_until(at).await;
            self.reads.pop_front();
            Ok(bytes)
        }

        async fn read_exact(&mut self, _buffer: &mut [u8]) -> Result<()> {
            unreachable!()
        }

        fn cancel(&mut self) {
            self.stopped.store(true, Ordering::Relaxed);
        }
    }

    #[tokio::test(start_paused = true)]
    async fn the_same_stream_is_measured_after_warmup_from_the_first_payload() {
        let started = Instant::now();
        let stopped = Arc::new(AtomicBool::new(false));
        let stream = ScriptedStream {
            reads: [(50, 9), (100, 90), (180, 7), (349, 12), (400, 43)]
                .into_iter()
                .map(|(millis, bytes)| (started + Duration::from_millis(millis), bytes))
                .collect(),
            stopped: stopped.clone(),
        };
        let mut first_measurement = None;
        let bytes = receive(
            vec![Box::new(stream)],
            Window {
                warmup: Duration::from_millis(100),
                measurement: Duration::from_millis(200),
            },
            |observation| {
                if matches!(observation, Observation::Started) {
                    first_measurement = Some(started.elapsed());
                }
            },
        )
        .await
        .unwrap();
        assert_eq!(first_measurement, Some(Duration::from_millis(150)));
        assert_eq!(started.elapsed(), Duration::from_millis(350));
        assert_eq!(bytes, 19);
        assert!(stopped.load(Ordering::Relaxed));
    }
}
