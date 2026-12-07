//! Initiator-side benchmark lifecycle.

use std::{
    collections::{HashMap, HashSet, VecDeque},
    sync::{
        Arc, Mutex,
        atomic::{AtomicU64, Ordering},
    },
    time::Duration,
};

use tokio::{
    sync::mpsc,
    task::{AbortHandle, JoinHandle},
    time::{Instant, MissedTickBehavior},
};

use crate::{
    Error, FlowInfo, FlowStage, LatencySample, LoadedLatencyReport, LossReport, LossSample,
    MeasurementPathReport, NetBenchConfig, NetBenchEvent, NetBenchFlow, NetBenchProbeConfig,
    NetBenchProbeReport, NetBenchReceiveStream, NetBenchReport, NetBenchSendStream,
    NetBenchSession, NetBenchTelemetry, PROTOCOL_VERSION, PathKind, Result, SCHEMA_VERSION,
    ThroughputDirection, ThroughputReport, ThroughputSample, TransportReport,
    config::{
        LOADED_LATENCY_INTERVAL, MAX_PROBE_RATE_PER_SECOND, latency_probe_budget,
        loaded_probe_budget, loss_probe_budget,
    },
    statistics::latency_report,
    throughput::{self, Observation, SETUP_TIMEOUT, Window},
    wire::{
        Capabilities, ControlMessage, PROBE_MAGIC, Probe, ProbeKind, read_control, write_control,
    },
};

const PATH_OBSERVATION_INTERVAL: Duration = Duration::from_millis(250);
type SendStream = Box<dyn NetBenchSendStream>;
type RecvStream = Box<dyn NetBenchReceiveStream>;

#[derive(Clone)]
struct Connection(Arc<dyn NetBenchSession>);

impl Connection {
    fn remote_id(&self) -> String {
        self.0.remote_peer_id()
    }

    fn telemetry(&self) -> NetBenchTelemetry {
        self.0.telemetry()
    }

    fn max_datagram_size(&self) -> Option<usize> {
        self.0.max_datagram_size()
    }

    async fn open_uni(&self) -> Result<SendStream> {
        Ok(self.0.open_bi().await?.into_split().0)
    }

    async fn accept_uni(&self) -> Result<RecvStream> {
        Ok(self.0.accept_bi().await?.into_split().1)
    }

    async fn send_datagram_wait(&self, bytes: Vec<u8>) -> Result<()> {
        self.0.send_datagram(bytes).await
    }

    async fn read_datagram(&self) -> Result<Vec<u8>> {
        self.0.read_datagram().await
    }
}

/// Starts benchmark business flows on a caller-owned authenticated session.
#[derive(Clone)]
pub struct NetBenchInitiator;

impl std::fmt::Debug for NetBenchInitiator {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.debug_struct("NetBenchInitiator").finish()
    }
}

impl Default for NetBenchInitiator {
    fn default() -> Self {
        Self::new()
    }
}

impl NetBenchInitiator {
    /// Creates an initiator which never dials or owns an endpoint/connection lifecycle.
    #[must_use]
    pub fn new() -> Self {
        Self
    }

    /// Runs a benchmark and returns only its final result.
    ///
    /// # Errors
    ///
    /// Returns a negotiation, measurement, timeout, cancellation, or peer error.
    pub async fn run(&self, flow: NetBenchFlow, config: NetBenchConfig) -> Result<NetBenchReport> {
        self.start(flow, config).await?.result().await
    }

    /// Runs only the low-bandwidth latency and loss probes.
    ///
    /// This does not open upload or download throughput streams and remains available when the
    /// peer denies bandwidth-saturating measurements.
    ///
    /// # Errors
    ///
    /// Returns a connection, negotiation, measurement, or peer error.
    pub async fn run_probes(
        &self,
        flow: NetBenchFlow,
        config: NetBenchProbeConfig,
    ) -> Result<NetBenchProbeReport> {
        let (event_tx, mut event_rx) = mpsc::channel(128);
        let drain = tokio::spawn(async move { while event_rx.recv().await.is_some() {} });
        let events = EventSink(event_tx);
        let overall_timeout = config.overall_timeout;
        let result =
            match tokio::time::timeout(overall_timeout, run_probe_benchmark(flow, config, &events))
                .await
            {
                Ok(result) => result,
                Err(_) => Err(Error::Timeout {
                    stage: "probe benchmark",
                }),
            };
        drop(events);
        let _ = drain.await;
        result
    }

    /// Starts a benchmark and returns an event stream plus final result handle.
    ///
    /// # Errors
    ///
    /// This method currently only fails if the benchmark task cannot be initialized.
    #[allow(
        clippy::unused_async,
        reason = "keeps the documented start(...).await API"
    )]
    pub async fn start(&self, flow: NetBenchFlow, config: NetBenchConfig) -> Result<NetBenchTest> {
        let (event_tx, event_rx) = mpsc::channel(128);
        let events = EventSink(event_tx);
        let overall_timeout = config.overall_timeout;
        let stage = BenchmarkStage::default();
        let task_stage = stage.clone();
        let task = tokio::spawn(async move {
            let result = if let Ok(result) = tokio::time::timeout(
                overall_timeout,
                run_benchmark(flow, config, &events, &task_stage),
            )
            .await
            {
                result
            } else {
                Err(Error::Timeout {
                    stage: task_stage.current(),
                })
            };
            if let Ok(report) = &result {
                events.send(NetBenchEvent::Finished(report.clone()));
            }
            result
        });
        let abort = task.abort_handle();

        Ok(NetBenchTest {
            events: event_rx,
            task: Some(task),
            abort,
        })
    }
}

/// A running benchmark.
#[derive(Debug)]
pub struct NetBenchTest {
    events: mpsc::Receiver<NetBenchEvent>,
    task: Option<JoinHandle<Result<NetBenchReport>>>,
    abort: AbortHandle,
}

impl NetBenchTest {
    /// Waits for the next progress event.
    pub async fn next(&mut self) -> Option<NetBenchEvent> {
        self.events.recv().await
    }

    /// Cancels the benchmark task without closing the caller-owned connection.
    ///
    /// Call [`Self::abort_and_wait`] when the caller must prove that the internal task has exited.
    pub fn cancel(&self) {
        self.abort.abort();
    }

    /// Returns whether the internal benchmark task has finished.
    #[must_use]
    pub fn is_finished(&self) -> bool {
        self.task.as_ref().is_none_or(JoinHandle::is_finished)
    }

    /// Cancels the benchmark and waits until its internal task has exited.
    ///
    /// # Errors
    ///
    /// Returns an error if the task panicked while cancellation was racing with completion.
    pub async fn abort_and_wait(mut self) -> Result<()> {
        self.cancel();
        let Some(task) = self.task.take() else {
            return Ok(());
        };
        match task.await {
            Ok(_) => Ok(()),
            Err(error) if error.is_cancelled() => Ok(()),
            Err(error) => Err(Error::Protocol(format!(
                "benchmark task failed while being cancelled: {error}"
            ))),
        }
    }

    /// Waits for the final report.
    ///
    /// Progress events not consumed through [`Self::next`] are drained internally so a caller can
    /// safely await only the result without filling the bounded event queue.
    ///
    /// # Errors
    ///
    /// Returns the terminal error from the benchmark task.
    pub async fn result(mut self) -> Result<NetBenchReport> {
        let mut task = self
            .task
            .take()
            .ok_or_else(|| Error::Protocol("benchmark result was already consumed".to_owned()))?;
        loop {
            tokio::select! {
                result = &mut task => return benchmark_task_result(result),
                event = self.events.recv() => {
                    if event.is_none() {
                        return benchmark_task_result(task.await);
                    }
                }
            }
        }
    }
}

fn benchmark_task_result(
    result: std::result::Result<Result<NetBenchReport>, tokio::task::JoinError>,
) -> Result<NetBenchReport> {
    match result {
        Ok(result) => result,
        Err(error) if error.is_cancelled() => Err(Error::Cancelled),
        Err(error) => Err(Error::Protocol(format!(
            "benchmark task ended without a result: {error}"
        ))),
    }
}

impl Drop for NetBenchTest {
    fn drop(&mut self) {
        self.cancel();
    }
}

#[derive(Clone, Debug)]
struct BenchmarkStage(Arc<Mutex<&'static str>>);

impl Default for BenchmarkStage {
    fn default() -> Self {
        Self(Arc::new(Mutex::new("flow setup")))
    }
}

impl BenchmarkStage {
    fn set(&self, stage: &'static str) {
        *lock_unpoisoned(&self.0) = stage;
    }

    fn current(&self) -> &'static str {
        *lock_unpoisoned(&self.0)
    }
}

fn lock_unpoisoned<T>(mutex: &Mutex<T>) -> std::sync::MutexGuard<'_, T> {
    mutex
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
}

#[derive(Clone)]
struct EventSink(mpsc::Sender<NetBenchEvent>);

impl EventSink {
    fn send(&self, event: NetBenchEvent) {
        let _ = self.0.try_send(event);
    }

    async fn send_required(&self, event: NetBenchEvent) {
        let _ = self.0.send(event).await;
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "linear ordering documents the benchmark state machine"
)]
async fn run_benchmark(
    flow: NetBenchFlow,
    config: NetBenchConfig,
    events: &EventSink,
    stage: &BenchmarkStage,
) -> Result<NetBenchReport> {
    let (session, mut control_send, mut control_recv) = flow.into_parts();
    let connection = Connection(session);
    let total_started = Instant::now();
    let connect_started = Instant::now();
    let peer_id = connection.remote_id();

    stage.set("protocol negotiation");
    events.send(NetBenchEvent::FlowStage(FlowStage::ControlStreamReady));
    write_control(
        &mut control_send,
        &ControlMessage::ClientHello {
            protocol_versions: vec![PROTOCOL_VERSION],
            capabilities: Capabilities {
                datagram_probes: true,
                loaded_latency: true,
                path_stats: true,
            },
        },
    )
    .await?;
    events.send(NetBenchEvent::FlowStage(FlowStage::ClientHelloSent));

    let hello = read_control(&mut control_recv).await?;
    let first_control_message_time = connect_started.elapsed();
    let ControlMessage::ServerHello {
        selected_version,
        limits,
        capabilities,
        continuous_throughput,
    } = hello
    else {
        return Err(peer_or_protocol_error(hello));
    };
    if selected_version != PROTOCOL_VERSION {
        return Err(Error::UnsupportedProtocolVersion);
    }
    events.send(NetBenchEvent::FlowStage(FlowStage::ServerHelloReceived {
        version: selected_version,
    }));
    if !capabilities.datagram_probes {
        return finish_with_error(
            &mut control_send,
            &mut control_recv,
            Error::Protocol("peer does not support Datagram probes".to_owned()),
        )
        .await;
    }
    if let Err(error) = validate_against_server_limits(&config, limits) {
        return finish_with_error(&mut control_send, &mut control_recv, error).await;
    }

    if !continuous_throughput {
        return finish_with_error(
            &mut control_send,
            &mut control_recv,
            Error::ContinuousThroughputUnsupported,
        )
        .await;
    }

    stage.set("path stabilization");
    let preparation_path = selected_path_kind(&connection);
    let (_, stabilization_time_to_direct) = stabilize_path(
        &connection,
        config.path_stabilization_timeout,
        connect_started,
        events,
    )
    .await;
    let before = TransportSnapshot::capture(&connection);
    let initial_path = before.0.path;
    events.send(NetBenchEvent::Ready(FlowInfo {
        negotiation_time: first_control_message_time,
        path: initial_path,
    }));
    let (path_monitor, path_monitor_state) = spawn_path_monitor(
        connection.clone(),
        events.clone(),
        connect_started,
        initial_path,
    );

    let mut test_id = 1_u64;

    stage.set("idle latency");
    events.send(NetBenchEvent::LatencyStarted);
    write_control(
        &mut control_send,
        &ControlMessage::StartLatency {
            test_id,
            duration_ms: duration_ms(config.latency_duration),
            interval_ms: duration_ms(config.latency_interval),
        },
    )
    .await?;
    let idle = measure_probes(
        connection.clone(),
        test_id,
        config.latency_duration,
        config.latency_interval,
        latency_probe_budget(
            duration_ms(config.latency_duration),
            duration_ms(config.latency_interval),
        )?,
        config.probe_timeout,
        ProbeEventMode::Latency(events.clone(), None),
    )
    .await?;
    write_control(&mut control_send, &ControlMessage::StopTest { test_id }).await?;
    let idle_latency = latency_report(&idle.rtts);
    test_id += 1;

    stage.set("loss probes");
    events.send(NetBenchEvent::LossStarted);
    write_control(
        &mut control_send,
        &ControlMessage::StartLoss {
            test_id,
            duration_ms: duration_ms(config.loss_duration),
            rate_per_second: config.loss_rate_per_second,
            timeout_ms: duration_ms(config.probe_timeout),
        },
    )
    .await?;
    let loss_interval =
        Duration::from_secs_f64(1.0 / f64::from(config.loss_rate_per_second.max(1)));
    let loss_samples = measure_probes(
        connection.clone(),
        test_id,
        config.loss_duration,
        loss_interval,
        loss_probe_budget(
            duration_ms(config.loss_duration),
            config.loss_rate_per_second,
        )?,
        config.probe_timeout,
        ProbeEventMode::Loss(events.clone()),
    )
    .await?;
    write_control(&mut control_send, &ControlMessage::StopTest { test_id }).await?;
    let loss = loss_samples.loss_report();
    events
        .send_required(NetBenchEvent::LossFinished(loss.clone()))
        .await;
    test_id += 1;

    stage.set("download throughput");
    let download_window = Window {
        warmup: wire_duration(config.download_warmup),
        measurement: wire_duration(config.download_duration),
    };
    let (download_started, start_download_probes) = tokio::sync::oneshot::channel();
    let download_rtt_max = AtomicU64::new(0);
    let download_future = download_phase(
        &connection,
        &mut control_send,
        &mut control_recv,
        test_id,
        download_window,
        config.parallel_streams,
        config.chunk_size,
        events,
        download_started,
        &download_rtt_max,
    );
    let download_probe_future = measure_loaded_latency(
        &connection,
        test_id,
        download_window.measurement,
        config.probe_timeout,
        events,
        start_download_probes,
        &download_rtt_max,
    );
    let (download, download_loaded) = tokio::try_join!(download_future, download_probe_future)?;
    test_id += 1;

    if !config.upload_warmup.is_zero()
        && !matches!(
            selected_path_kind(&connection),
            PathKind::Direct | PathKind::DirectIpv4 | PathKind::DirectIpv6
        )
    {
        let _ = stabilize_path(
            &connection,
            config.path_stabilization_timeout,
            connect_started,
            events,
        )
        .await;
    }

    stage.set("upload throughput");
    let upload_window = Window {
        warmup: wire_duration(config.upload_warmup),
        measurement: wire_duration(config.upload_duration),
    };
    let (upload_started, start_upload_probes) = tokio::sync::oneshot::channel();
    let upload_rtt_max = AtomicU64::new(0);
    let upload_future = upload_phase(
        &connection,
        &mut control_send,
        &mut control_recv,
        test_id,
        upload_window,
        config.parallel_streams,
        config.chunk_size,
        events,
        upload_started,
        &upload_rtt_max,
    );
    let upload_probe_future = measure_loaded_latency(
        &connection,
        test_id,
        upload_window.measurement,
        config.probe_timeout,
        events,
        start_upload_probes,
        &upload_rtt_max,
    );
    let (upload, upload_loaded) = tokio::try_join!(upload_future, upload_probe_future)?;

    stage.set("finalization");
    path_monitor.abort_and_wait().await;
    let after = TransportSnapshot::capture(&connection);
    let mut path_monitor_state = lock_unpoisoned(&path_monitor_state).clone();
    path_monitor_state.observe(after.0.path, connect_started.elapsed());
    let path_report = path_monitor_state.report(
        preparation_path,
        initial_path,
        first_control_message_time,
        stabilization_time_to_direct,
    );
    let download_p50 = latency_report(&download_loaded.rtts).p50;
    let upload_p50 = latency_report(&upload_loaded.rtts).p50;
    let loaded_latency = LoadedLatencyReport {
        idle_p50: idle_latency.p50,
        download_p50,
        download_increase: download_p50.saturating_sub(idle_latency.p50),
        upload_p50,
        upload_increase: upload_p50.saturating_sub(idle_latency.p50),
    };

    finish_flow(&mut control_send, &mut control_recv).await?;

    Ok(NetBenchReport {
        schema_version: SCHEMA_VERSION,
        protocol_version: selected_version,
        peer_id,
        total_duration: total_started.elapsed(),
        path: path_report,
        idle_latency,
        loss,
        download,
        upload,
        loaded_latency,
        transport: after.delta(before),
    })
}

#[allow(
    clippy::too_many_lines,
    reason = "mirrors the full benchmark negotiation while omitting all throughput phases"
)]
async fn run_probe_benchmark(
    flow: NetBenchFlow,
    config: NetBenchProbeConfig,
    events: &EventSink,
) -> Result<NetBenchProbeReport> {
    let (session, mut control_send, mut control_recv) = flow.into_parts();
    let connection = Connection(session);
    let total_started = Instant::now();
    let connect_started = Instant::now();
    let peer_id = connection.remote_id();

    events.send(NetBenchEvent::FlowStage(FlowStage::ControlStreamReady));
    write_control(
        &mut control_send,
        &ControlMessage::ClientHello {
            protocol_versions: vec![PROTOCOL_VERSION],
            capabilities: Capabilities {
                datagram_probes: true,
                loaded_latency: false,
                path_stats: true,
            },
        },
    )
    .await?;
    events.send(NetBenchEvent::FlowStage(FlowStage::ClientHelloSent));

    let hello = read_control(&mut control_recv).await?;
    let first_control_message_time = connect_started.elapsed();
    let ControlMessage::ServerHello {
        selected_version,
        limits,
        capabilities,
        ..
    } = hello
    else {
        return Err(peer_or_protocol_error(hello));
    };
    if selected_version != PROTOCOL_VERSION {
        return Err(Error::UnsupportedProtocolVersion);
    }
    events.send(NetBenchEvent::FlowStage(FlowStage::ServerHelloReceived {
        version: selected_version,
    }));
    if !capabilities.datagram_probes {
        return finish_with_error(
            &mut control_send,
            &mut control_recv,
            Error::Protocol("peer does not support Datagram probes".to_owned()),
        )
        .await;
    }
    if let Err(error) = validate_probes_against_server_limits(&config, limits) {
        return finish_with_error(&mut control_send, &mut control_recv, error).await;
    }

    let preparation_path = selected_path_kind(&connection);
    let (_, stabilization_time_to_direct) = stabilize_path(
        &connection,
        config.path_stabilization_timeout,
        connect_started,
        events,
    )
    .await;
    let before = TransportSnapshot::capture(&connection);
    let initial_path = before.0.path;
    events.send(NetBenchEvent::Ready(FlowInfo {
        negotiation_time: first_control_message_time,
        path: initial_path,
    }));
    let (path_monitor, path_monitor_state) = spawn_path_monitor(
        connection.clone(),
        events.clone(),
        connect_started,
        initial_path,
    );

    let mut test_id = 1_u64;
    events.send(NetBenchEvent::LatencyStarted);
    write_control(
        &mut control_send,
        &ControlMessage::StartLatency {
            test_id,
            duration_ms: duration_ms(config.latency_duration),
            interval_ms: duration_ms(config.latency_interval),
        },
    )
    .await?;
    let idle = measure_probes(
        connection.clone(),
        test_id,
        config.latency_duration,
        config.latency_interval,
        latency_probe_budget(
            duration_ms(config.latency_duration),
            duration_ms(config.latency_interval),
        )?,
        config.probe_timeout,
        ProbeEventMode::Latency(events.clone(), None),
    )
    .await?;
    write_control(&mut control_send, &ControlMessage::StopTest { test_id }).await?;
    let idle_latency = latency_report(&idle.rtts);
    test_id += 1;

    events.send(NetBenchEvent::LossStarted);
    write_control(
        &mut control_send,
        &ControlMessage::StartLoss {
            test_id,
            duration_ms: duration_ms(config.loss_duration),
            rate_per_second: config.loss_rate_per_second,
            timeout_ms: duration_ms(config.probe_timeout),
        },
    )
    .await?;
    let loss_interval =
        Duration::from_secs_f64(1.0 / f64::from(config.loss_rate_per_second.max(1)));
    let loss_samples = measure_probes(
        connection.clone(),
        test_id,
        config.loss_duration,
        loss_interval,
        loss_probe_budget(
            duration_ms(config.loss_duration),
            config.loss_rate_per_second,
        )?,
        config.probe_timeout,
        ProbeEventMode::Loss(events.clone()),
    )
    .await?;
    write_control(&mut control_send, &ControlMessage::StopTest { test_id }).await?;
    let loss = loss_samples.loss_report();
    events
        .send_required(NetBenchEvent::LossFinished(loss.clone()))
        .await;

    path_monitor.abort_and_wait().await;
    let after = TransportSnapshot::capture(&connection);
    let mut path_monitor_state = lock_unpoisoned(&path_monitor_state).clone();
    path_monitor_state.observe(after.0.path, connect_started.elapsed());
    let path_report = path_monitor_state.report(
        preparation_path,
        initial_path,
        first_control_message_time,
        stabilization_time_to_direct,
    );
    finish_flow(&mut control_send, &mut control_recv).await?;

    Ok(NetBenchProbeReport {
        schema_version: SCHEMA_VERSION,
        protocol_version: selected_version,
        peer_id,
        total_duration: total_started.elapsed(),
        path: path_report,
        idle_latency,
        loss,
        transport: after.delta(before),
    })
}

fn validate_against_server_limits(
    config: &NetBenchConfig,
    limits: crate::wire::ServerLimits,
) -> Result<()> {
    validate_probe_parameters(
        config.latency_duration,
        config.latency_interval,
        config.loss_duration,
        config.loss_rate_per_second,
    )?;
    if limits.parallel_streams == 0 {
        return Err(Error::ThroughputDeniedByPeer);
    }
    if config.parallel_streams == 0 {
        return Err(Error::Protocol(
            "parallel stream count must be greater than zero".to_owned(),
        ));
    }
    if config.chunk_size == 0 {
        return Err(Error::Protocol(
            "throughput chunk size must be greater than zero".to_owned(),
        ));
    }
    if duration_ms(config.download_duration) == 0 || duration_ms(config.upload_duration) == 0 {
        return Err(Error::Protocol(
            "throughput durations must be at least one millisecond".to_owned(),
        ));
    }
    let maximum = Duration::from_millis(u64::from(limits.test_duration_ms));
    for duration in [
        config.latency_duration,
        config.loss_duration,
        config
            .download_warmup
            .saturating_add(config.download_duration),
        config.upload_warmup.saturating_add(config.upload_duration),
        config.download_warmup,
        config.upload_warmup,
    ] {
        if !duration.is_zero() && duration_ms(duration) == 0 {
            return Err(Error::Protocol(
                "phase durations must be zero or at least one millisecond".to_owned(),
            ));
        }
        if duration > maximum {
            return Err(Error::DurationLimitExceeded {
                requested: duration,
                maximum,
            });
        }
    }
    if config.parallel_streams > limits.parallel_streams {
        return Err(Error::Protocol(format!(
            "requested {} streams but server allows {}",
            config.parallel_streams, limits.parallel_streams
        )));
    }
    if config.chunk_size > limits.chunk_size {
        return Err(Error::Protocol(format!(
            "requested {} byte chunks but server allows {}",
            config.chunk_size, limits.chunk_size
        )));
    }
    Ok(())
}

fn validate_probes_against_server_limits(
    config: &NetBenchProbeConfig,
    limits: crate::wire::ServerLimits,
) -> Result<()> {
    validate_probe_parameters(
        config.latency_duration,
        config.latency_interval,
        config.loss_duration,
        config.loss_rate_per_second,
    )?;
    let maximum = Duration::from_millis(u64::from(limits.test_duration_ms));
    for duration in [config.latency_duration, config.loss_duration] {
        if duration > maximum {
            return Err(Error::DurationLimitExceeded {
                requested: duration,
                maximum,
            });
        }
    }
    Ok(())
}

fn validate_probe_parameters(
    latency_duration: Duration,
    latency_interval: Duration,
    loss_duration: Duration,
    loss_rate_per_second: u32,
) -> Result<()> {
    if duration_ms(latency_duration) == 0 || duration_ms(loss_duration) == 0 {
        return Err(Error::Protocol(
            "probe durations must be at least one millisecond".to_owned(),
        ));
    }
    if duration_ms(latency_interval) == 0 {
        return Err(Error::Protocol(
            "latency probe interval must be at least one millisecond".to_owned(),
        ));
    }
    if !(1..=MAX_PROBE_RATE_PER_SECOND).contains(&loss_rate_per_second) {
        return Err(Error::Protocol(format!(
            "loss probe rate must be within 1..={MAX_PROBE_RATE_PER_SECOND} per second"
        )));
    }
    Ok(())
}

async fn finish_with_error<T>(
    send: &mut SendStream,
    recv: &mut RecvStream,
    error: Error,
) -> Result<T> {
    finish_flow(send, recv).await?;
    Err(error)
}

fn peer_or_protocol_error(message: ControlMessage) -> Error {
    match message {
        ControlMessage::Error {
            code,
            message: peer_message,
        } => Error::Peer {
            code: code as u16,
            message: peer_message,
        },
        other => Error::Protocol(format!("expected ServerHello, received {other:?}")),
    }
}

async fn stabilize_path(
    connection: &Connection,
    timeout: Duration,
    connect_started: Instant,
    events: &EventSink,
) -> (PathKind, Option<Duration>) {
    let deadline = Instant::now() + timeout;
    let mut previous = None;
    loop {
        let kind = selected_path_kind(connection);
        if previous != Some(kind) {
            events.send(NetBenchEvent::FlowStage(FlowStage::PathObserved {
                path: kind,
            }));
            previous = Some(kind);
        }
        if matches!(
            kind,
            PathKind::Direct | PathKind::DirectIpv4 | PathKind::DirectIpv6
        ) {
            let elapsed = connect_started.elapsed();
            events.send(NetBenchEvent::FlowStage(FlowStage::DirectPathSelected {
                elapsed,
            }));
            return (kind, Some(elapsed));
        }
        if Instant::now() >= deadline {
            if kind == PathKind::Relay {
                events.send(NetBenchEvent::FlowStage(FlowStage::RelayRetained {
                    waited: timeout,
                }));
            }
            return (kind, None);
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
}

#[derive(Clone)]
enum ProbeEventMode<'a> {
    Latency(EventSink, Option<&'a AtomicU64>),
    Loss(EventSink),
}

struct ProbeResults {
    sent: u64,
    received: u64,
    target: u64,
    duplicated: u64,
    reordered: u64,
    rtts: Vec<Duration>,
}

impl ProbeResults {
    #[allow(
        clippy::cast_precision_loss,
        reason = "ratios are intentionally reported as f64"
    )]
    fn loss_report(&self) -> LossReport {
        let timed_out = self.sent.saturating_sub(self.received);
        LossReport {
            target: self.target,
            sent: self.sent,
            received: self.received,
            timed_out,
            duplicated: self.duplicated,
            reordered: self.reordered,
            timeout_ratio: if self.sent == 0 {
                0.0
            } else {
                timed_out as f64 / self.sent as f64
            },
        }
    }
}

#[allow(
    clippy::too_many_lines,
    reason = "one select loop owns probe admission, reception and deadlines"
)]
async fn measure_probes(
    connection: Connection,
    test_id: u64,
    duration: Duration,
    interval: Duration,
    max_requests: u64,
    timeout: Duration,
    mode: ProbeEventMode<'_>,
) -> Result<ProbeResults> {
    if connection.max_datagram_size().is_none() {
        return Err(Error::Protocol(
            "QUIC Datagram is unavailable on this connection".to_owned(),
        ));
    }

    let started = Instant::now();
    let fixed_count = matches!(&mode, ProbeEventMode::Loss(_));
    let mut send_deadline = started + duration;
    if fixed_count {
        // Permit ordinary scheduler jitter without breaking cadence or extending a stalled send indefinitely.
        send_deadline += crate::config::LOSS_SEND_ALLOWANCE;
    }
    let final_deadline = send_deadline + timeout;
    let mut ticker = tokio::time::interval_at(started, interval.max(Duration::from_millis(1)));
    ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let progress_interval = Duration::from_millis(100);
    let mut progress_ticker =
        tokio::time::interval_at(started + progress_interval, progress_interval);
    progress_ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
    let mut sent_at = HashMap::<u64, Instant>::new();
    let mut received = HashSet::<u64>::new();
    let mut sequence = 0_u64;
    let mut duplicated = 0_u64;
    let mut reordered = 0_u64;
    let mut highest_received = None::<u64>;
    let mut rtts = Vec::new();
    let mut sending_probe = false;
    let submission = send_probe(&connection, test_id, sequence, send_deadline);
    tokio::pin!(submission);

    loop {
        let now = Instant::now();
        if now >= final_deadline {
            break;
        }
        let sending = sequence < max_requests && now < send_deadline;
        if !sending
            && !sending_probe
            && loss_progress(max_requests, &sent_at, &received, now, timeout).outstanding == 0
        {
            break;
        }
        tokio::select! {
            biased;
            result = &mut submission, if sending_probe => {
                sending_probe = false;
                if let Some(sent) = result? {
                    sent_at.insert(sequence, sent);
                    sequence += 1;
                    submission.set(send_probe(&connection, test_id, sequence, send_deadline));
                    if fixed_count {
                        ticker.reset_at(sent + interval);
                    }
                    if sequence == 1 && fixed_count {
                        emit_loss_progress(&mode, max_requests, &sent_at, &received, timeout);
                        progress_ticker.reset();
                    }
                }
            }
            () = tokio::time::sleep_until(final_deadline) => break,
            () = tokio::time::sleep_until(send_deadline), if sending && !sending_probe => {}
            _ = ticker.tick(), if sending && !sending_probe => sending_probe = true,
            _ = progress_ticker.tick(), if fixed_count => {
                emit_loss_progress(&mode, max_requests, &sent_at, &received, timeout);
            }
            datagram = connection.read_datagram() => {
                let bytes = datagram.map_err(Error::network)?;
                let Ok(probe) = postcard::from_bytes::<Probe>(&bytes) else {
                    continue;
                };
                if probe.magic != PROBE_MAGIC || probe.test_id != test_id || probe.kind != ProbeKind::Response {
                    continue;
                }
                let Some(sent) = sent_at.get(&probe.sequence) else {
                    continue;
                };
                let rtt = sent.elapsed();
                if rtt >= timeout {
                    continue;
                }
                if !received.insert(probe.sequence) {
                    duplicated += 1;
                    continue;
                }
                if highest_received.is_some_and(|highest| probe.sequence < highest) {
                    reordered += 1;
                }
                highest_received = Some(highest_received.map_or(probe.sequence, |value| value.max(probe.sequence)));
                rtts.push(rtt);
                match &mode {
                    ProbeEventMode::Latency(events, loaded_rtt_max) => {
                        if let Some(maximum) = loaded_rtt_max {
                            maximum.fetch_max(u64::try_from(rtt.as_nanos()).unwrap_or(u64::MAX), Ordering::Relaxed);
                        }
                        events.send(NetBenchEvent::LatencySample(LatencySample { sequence: probe.sequence, rtt }));
                    }
                    ProbeEventMode::Loss(_) => {}
                }
            }
        }
    }

    Ok(ProbeResults {
        target: max_requests,
        sent: sequence,
        received: received.len() as u64,
        duplicated,
        reordered,
        rtts,
    })
}

async fn send_probe(
    connection: &Connection,
    test_id: u64,
    sequence: u64,
    send_deadline: Instant,
) -> Result<Option<Instant>> {
    // The deadline can pass while select is waiting for the send tick.
    if Instant::now() >= send_deadline {
        return Ok(None);
    }
    let payload = postcard::to_allocvec(&Probe {
        magic: PROBE_MAGIC,
        test_id,
        sequence,
        kind: ProbeKind::Request,
    })?;
    match tokio::time::timeout_at(send_deadline, connection.send_datagram_wait(payload)).await {
        Ok(result) => {
            result.map_err(Error::network)?;
            Ok(Some(Instant::now()))
        }
        Err(_) => Ok(None),
    }
}

fn emit_loss_progress(
    mode: &ProbeEventMode<'_>,
    target: u64,
    sent_at: &HashMap<u64, Instant>,
    received: &HashSet<u64>,
    timeout: Duration,
) {
    if let ProbeEventMode::Loss(events) = mode {
        events.send(NetBenchEvent::LossSample(loss_progress(
            target,
            sent_at,
            received,
            Instant::now(),
            timeout,
        )));
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "progress ratios are intentionally reported as f64"
)]
fn loss_progress(
    target: u64,
    sent_at: &HashMap<u64, Instant>,
    received: &HashSet<u64>,
    now: Instant,
    timeout: Duration,
) -> LossSample {
    let sent = sent_at.len() as u64;
    let timed_out = sent_at
        .iter()
        .filter(|(sequence, sent)| {
            !received.contains(sequence) && now.saturating_duration_since(**sent) >= timeout
        })
        .count() as u64;
    let received = received.len() as u64;
    LossSample {
        target,
        sent,
        received,
        timed_out,
        outstanding: sent.saturating_sub(received).saturating_sub(timed_out),
        timeout_ratio: if sent == 0 {
            0.0
        } else {
            timed_out as f64 / sent as f64
        },
    }
}

#[allow(clippy::too_many_arguments)]
async fn measure_loaded_latency(
    connection: &Connection,
    test_id: u64,
    duration: Duration,
    timeout: Duration,
    events: &EventSink,
    started: tokio::sync::oneshot::Receiver<()>,
    loaded_rtt_max: &AtomicU64,
) -> Result<ProbeResults> {
    // The throughput future owns the typed setup error if no measurement began.
    if started.await.is_err() {
        return std::future::pending().await;
    }
    measure_probes(
        connection.clone(),
        test_id,
        duration,
        LOADED_LATENCY_INTERVAL,
        loaded_probe_budget(duration),
        timeout,
        ProbeEventMode::Latency(events.clone(), Some(loaded_rtt_max)),
    )
    .await
}

#[allow(
    clippy::too_many_arguments,
    reason = "one direction owns its control and probe handoff"
)]
async fn download_phase(
    connection: &Connection,
    control_send: &mut SendStream,
    control_recv: &mut RecvStream,
    test_id: u64,
    window: Window,
    streams: u16,
    chunk_size: u32,
    events: &EventSink,
    probe_start: tokio::sync::oneshot::Sender<()>,
    loaded_rtt_max: &AtomicU64,
) -> Result<ThroughputReport> {
    write_control(
        control_send,
        &ControlMessage::StartDownload {
            test_id,
            duration_ms: duration_ms(window.measurement),
            streams,
            chunk_size,
            warmup_ms: Some(duration_ms(window.warmup)),
        },
    )
    .await?;

    let download_streams = tokio::time::timeout(SETUP_TIMEOUT, async {
        let mut download_streams = Vec::with_capacity(usize::from(streams));
        for _ in 0..streams {
            let mut stream = connection.accept_uni().await?;
            let mut magic = [0_u8; 1];
            stream.read_exact(&mut magic).await?;
            if magic[0] != 0x44 {
                return Err(Error::Protocol(
                    "download stream has an invalid pre-measurement header".to_owned(),
                ));
            }
            download_streams.push(stream);
        }
        expect_ready(control_recv, test_id).await?;
        Ok::<_, Error>(download_streams)
    })
    .await
    .map_err(|_| Error::Timeout {
        stage: "download stream setup",
    })??;

    if !window.warmup.is_zero() {
        events.send(NetBenchEvent::DownloadWarmupStarted);
    }
    write_control(control_send, &ControlMessage::TestReady { test_id }).await?;
    let mut probe_start = Some(probe_start);
    let mut samples = VecDeque::from([(Duration::ZERO, 0)]);
    let received_bytes =
        throughput::receive(download_streams, window, |observation| match observation {
            Observation::Started => {
                events.send(NetBenchEvent::DownloadStarted);
                if let Some(started) = probe_start.take() {
                    let _ = started.send(());
                }
            }
            Observation::Sample { elapsed, bytes } => events.send(NetBenchEvent::DownloadSample(
                throughput_sample(&mut samples, ThroughputDirection::Download, elapsed, bytes),
            )),
        })
        .await?;
    let cleanup = throughput::download_cleanup_timeout(Duration::from_nanos(
        loaded_rtt_max.load(Ordering::Relaxed),
    ));
    tokio::time::timeout(cleanup, async {
        write_control(control_send, &ControlMessage::StopTest { test_id }).await?;
        expect_finished(control_recv, test_id).await
    })
    .await
    .map_err(|_| Error::Timeout {
        stage: "download cleanup",
    })??;
    Ok(throughput_report(
        received_bytes,
        window.measurement,
        streams,
    ))
}

#[allow(
    clippy::too_many_arguments,
    reason = "one direction owns its control and probe handoff"
)]
async fn upload_phase(
    connection: &Connection,
    control_send: &mut SendStream,
    control_recv: &mut RecvStream,
    test_id: u64,
    window: Window,
    streams: u16,
    chunk_size: u32,
    events: &EventSink,
    probe_start: tokio::sync::oneshot::Sender<()>,
    loaded_rtt_max: &AtomicU64,
) -> Result<ThroughputReport> {
    write_control(
        control_send,
        &ControlMessage::StartUpload {
            test_id,
            duration_ms: duration_ms(window.measurement),
            streams,
            chunk_size,
            warmup_ms: Some(duration_ms(window.warmup)),
        },
    )
    .await?;

    let upload_streams = tokio::time::timeout(SETUP_TIMEOUT, async {
        let mut upload_streams = Vec::with_capacity(usize::from(streams));
        for _ in 0..streams {
            let mut stream = connection.open_uni().await?;
            stream.write_all(&[0x55]).await?;
            upload_streams.push(stream);
        }
        expect_ready(control_recv, test_id).await?;
        Ok::<_, Error>(upload_streams)
    })
    .await
    .map_err(|_| Error::Timeout {
        stage: "upload stream setup",
    })??;

    if !window.warmup.is_zero() {
        events.send(NetBenchEvent::UploadWarmupStarted);
    }
    let send_deadline = Instant::now() + window.total() + SETUP_TIMEOUT;
    let send = throughput::send(
        upload_streams,
        send_deadline,
        usize::try_from(chunk_size).map_err(Error::network)?,
        None,
    );
    let receive_report = async {
        let mut probe_start = Some(probe_start);
        let mut samples = VecDeque::from([(Duration::ZERO, 0)]);
        loop {
            match read_control(control_recv).await? {
                ControlMessage::MeasurementStarted { test_id: actual }
                    if actual == test_id && probe_start.is_some() =>
                {
                    events.send(NetBenchEvent::UploadStarted);
                    if let Some(started) = probe_start.take() {
                        let _ = started.send(());
                    }
                }
                ControlMessage::ThroughputProgress {
                    test_id: actual,
                    received_bytes,
                    duration_ns,
                } if actual == test_id && probe_start.is_none() => {
                    let elapsed = Duration::from_nanos(duration_ns).min(window.measurement);
                    events.send(NetBenchEvent::UploadSample(throughput_sample(
                        &mut samples,
                        ThroughputDirection::Upload,
                        elapsed,
                        received_bytes,
                    )));
                }
                ControlMessage::TestFinished {
                    test_id: actual,
                    received_bytes,
                    duration_ns,
                } if actual == test_id
                    && probe_start.is_none()
                    && Duration::from_nanos(duration_ns) == window.measurement =>
                {
                    return Ok(received_bytes);
                }
                message => return Err(peer_or_protocol_error(message)),
            }
        }
    };
    let completion = async { tokio::try_join!(send, receive_report) };
    tokio::pin!(completion);
    let ((), received_bytes) = tokio::select! {
        result = &mut completion => result,
        () = tokio::time::sleep_until(send_deadline) => {
            let cleanup = throughput::cleanup_timeout(Duration::from_nanos(loaded_rtt_max.load(Ordering::Relaxed)));
            tokio::time::timeout_at(send_deadline + cleanup, &mut completion)
                .await.map_err(|_| Error::Timeout { stage: "upload completion" })?
        }
    }?;
    Ok(throughput_report(
        received_bytes,
        window.measurement,
        streams,
    ))
}

#[allow(
    clippy::cast_precision_loss,
    reason = "reported sample rates use floating point"
)]
fn throughput_sample(
    samples: &mut VecDeque<(Duration, u64)>,
    direction: ThroughputDirection,
    elapsed: Duration,
    received_bytes: u64,
) -> ThroughputSample {
    samples.push_back((elapsed, received_bytes));
    if samples.len() > 5 {
        samples.pop_front();
    }
    let (previous_time, previous_bytes) = samples.front().copied().unwrap_or_default();
    let duration = elapsed.saturating_sub(previous_time);
    let interval_bps = if duration.is_zero() {
        0.0
    } else {
        received_bytes.saturating_sub(previous_bytes) as f64 * 8.0 / duration.as_secs_f64()
    };
    ThroughputSample {
        direction,
        elapsed,
        received_bytes,
        interval_bps,
    }
}

async fn expect_ready(control_recv: &mut RecvStream, expected_test_id: u64) -> Result<()> {
    match read_control(control_recv).await? {
        ControlMessage::TestReady { test_id } if test_id == expected_test_id => Ok(()),
        ControlMessage::TestReady { test_id } => Err(Error::Protocol(format!(
            "received readiness for test {test_id}, expected {expected_test_id}"
        ))),
        ControlMessage::Error { code, message } => Err(Error::Peer {
            code: code as u16,
            message,
        }),
        message => Err(Error::Protocol(format!(
            "expected TestReady, received {message:?}"
        ))),
    }
}

#[derive(Clone, Debug)]
struct PathMonitorState {
    last_path: PathKind,
    path_changed: bool,
    unknown_path_observed: bool,
    time_to_direct: Option<Duration>,
}

impl PathMonitorState {
    fn new(initial_path: PathKind) -> Self {
        Self {
            last_path: initial_path,
            path_changed: false,
            unknown_path_observed: initial_path == PathKind::Unknown,
            time_to_direct: None,
        }
    }

    fn observe(&mut self, current: PathKind, elapsed: Duration) -> bool {
        self.unknown_path_observed |= current == PathKind::Unknown;
        if current == self.last_path {
            return false;
        }
        self.path_changed = true;
        if self.last_path == PathKind::Relay
            && matches!(
                current,
                PathKind::Direct | PathKind::DirectIpv4 | PathKind::DirectIpv6
            )
            && self.time_to_direct.is_none()
        {
            self.time_to_direct = Some(elapsed);
        }
        self.last_path = current;
        true
    }

    fn report(
        self,
        preparation_path: PathKind,
        initial_path: PathKind,
        negotiation_time: Duration,
        stabilization_time_to_direct: Option<Duration>,
    ) -> MeasurementPathReport {
        let preparation_transition = if preparation_path == PathKind::Relay {
            stabilization_time_to_direct
        } else {
            None
        };
        let time_to_direct = preparation_transition.or(self.time_to_direct);
        MeasurementPathReport {
            negotiation_time,
            preparation_path,
            initial_path,
            final_path: self.last_path,
            path_changed: self.path_changed,
            unknown_path_observed: self.unknown_path_observed,
            observation_interval: PATH_OBSERVATION_INTERVAL,
            became_direct: time_to_direct.is_some(),
            time_to_direct,
        }
    }
}

fn spawn_path_monitor(
    connection: Connection,
    events: EventSink,
    flow_started: Instant,
    initial_path: PathKind,
) -> (AbortOnDropTask<()>, Arc<Mutex<PathMonitorState>>) {
    // Seed from the same synchronous snapshot as transport counters. Reading inside
    // the task would lose changes before its first poll.
    let state = Arc::new(Mutex::new(PathMonitorState::new(initial_path)));
    let task_state = Arc::clone(&state);
    let task = AbortOnDropTask::new(tokio::spawn(async move {
        let mut ticker = tokio::time::interval(PATH_OBSERVATION_INTERVAL);
        ticker.set_missed_tick_behavior(MissedTickBehavior::Delay);
        loop {
            ticker.tick().await;
            let current = selected_path_kind(&connection);
            let changed = lock_unpoisoned(&task_state).observe(current, flow_started.elapsed());
            if changed {
                events.send(NetBenchEvent::FlowStage(FlowStage::PathObserved {
                    path: current,
                }));
            }
        }
    }));
    (task, state)
}

#[derive(Debug)]
struct AbortOnDropTask<T>(Option<JoinHandle<T>>);

impl<T> AbortOnDropTask<T> {
    fn new(task: JoinHandle<T>) -> Self {
        Self(Some(task))
    }

    async fn abort_and_wait(mut self) {
        if let Some(task) = self.0.take() {
            task.abort();
            let _ = task.await;
        }
    }
}

impl<T> Drop for AbortOnDropTask<T> {
    fn drop(&mut self) {
        if let Some(task) = &self.0 {
            task.abort();
        }
    }
}

async fn expect_finished(recv: &mut RecvStream, expected_test_id: u64) -> Result<(u64, Duration)> {
    match read_control(recv).await? {
        ControlMessage::TestFinished {
            test_id,
            received_bytes,
            duration_ns,
        } if test_id == expected_test_id => Ok((received_bytes, Duration::from_nanos(duration_ns))),
        ControlMessage::Error { code, message } => Err(Error::Peer {
            code: code as u16,
            message,
        }),
        other => Err(Error::Protocol(format!(
            "expected TestFinished({expected_test_id}), received {other:?}"
        ))),
    }
}

async fn finish_flow(send: &mut SendStream, recv: &mut RecvStream) -> Result<()> {
    write_control(send, &ControlMessage::FlowFinished).await?;
    match read_control(recv).await? {
        ControlMessage::FlowFinishedAck => {
            send.finish().map_err(Error::network)?;
            Ok(())
        }
        ControlMessage::Error { code, message } => Err(Error::Peer {
            code: code as u16,
            message,
        }),
        other => Err(Error::Protocol(format!(
            "expected FlowFinishedAck, received {other:?}"
        ))),
    }
}

#[allow(
    clippy::cast_precision_loss,
    reason = "throughput is intentionally reported as f64"
)]
fn throughput_report(bytes: u64, duration: Duration, streams: u16) -> ThroughputReport {
    ThroughputReport {
        received_bytes: bytes,
        measurement_duration: duration,
        bits_per_second: if duration.is_zero() {
            0.0
        } else {
            bytes as f64 * 8.0 / duration.as_secs_f64()
        },
        streams,
    }
}

fn selected_path_kind(connection: &Connection) -> PathKind {
    connection.telemetry().path
}

#[derive(Clone, Copy)]
struct TransportSnapshot(NetBenchTelemetry);

impl TransportSnapshot {
    fn capture(connection: &Connection) -> Self {
        Self(connection.telemetry())
    }

    fn delta(self, before: Self) -> TransportReport {
        TransportReport {
            lost_packets: counter_delta(before.0.lost_packets, self.0.lost_packets),
            lost_bytes: counter_delta(before.0.lost_bytes, self.0.lost_bytes),
            congestion_events: counter_delta(before.0.congestion_events, self.0.congestion_events),
            udp_rx_datagrams: counter_delta(before.0.rx_datagrams, self.0.rx_datagrams),
            udp_tx_datagrams: counter_delta(before.0.tx_datagrams, self.0.tx_datagrams),
            current_mtu: self.0.current_mtu,
            black_holes_detected: counter_delta(
                before.0.black_holes_detected,
                self.0.black_holes_detected,
            ),
            final_rtt: self.0.rtt,
        }
    }
}

fn counter_delta(
    before: Option<crate::CounterSnapshot>,
    after: Option<crate::CounterSnapshot>,
) -> crate::CounterDelta {
    use crate::CounterDelta;
    match (before, after) {
        (Some(before), Some(after)) if before.scope != after.scope => CounterDelta::ScopeChanged,
        (Some(before), Some(after)) => after
            .value
            .checked_sub(before.value)
            .map_or(CounterDelta::Reset, CounterDelta::Measured),
        _ => CounterDelta::Unavailable,
    }
}

fn wire_duration(duration: Duration) -> Duration {
    Duration::from_millis(u64::from(duration_ms(duration)))
}

fn duration_ms(duration: Duration) -> u32 {
    u32::try_from(duration.as_millis()).unwrap_or(u32::MAX)
}

#[cfg(test)]
mod tests;
