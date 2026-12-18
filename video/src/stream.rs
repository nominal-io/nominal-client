use std::sync::Arc;
use std::sync::Mutex;
use std::sync::MutexGuard;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use gstreamer_video as gst_video;
use log::debug;
use log::error;
use log::info;
use log::warn;

use crate::args::Codec;
use crate::args::Level;
use crate::args::Sink;
use crate::args::Src;
use crate::args::StreamOptions;
use crate::bus::BusOutcome;
use crate::bus::handle_message;
use crate::error::VideoError;
use crate::pipeline::APPSINK_ENCODED_NAME;
use crate::pipeline::APPSINK_NAME;
use crate::pipeline::APPSRC_NAME;
use crate::pipeline::CreatePipeline;
use crate::pipeline::ENCODER_NAME;
use crate::pipeline::build_branch;
use crate::pipeline::h264_encoder_choice;
use crate::pipeline::link_tee_branch;
use crate::pipeline::webrtcbin_name;
use crate::reconnect::FatalSlot;
use crate::reconnect::retry_reconnect;
use crate::whip::negotiate_whip;

/// NTP reference caps used for ReferenceTimestampMeta.
fn ntp_caps() -> gst::Caps {
    gst::Caps::builder("timestamp/x-ntp").build()
}

pub struct Frame {
    map: gst::MappedBuffer<gst::buffer::Readable>,
    width: u32,
    height: u32,
    stride: usize,
    format: String,
    timestamp_ns: Option<u64>,
}

impl Frame {
    pub fn width(&self) -> u32 {
        self.width
    }

    pub fn height(&self) -> u32 {
        self.height
    }

    pub fn format(&self) -> &str {
        &self.format
    }

    pub fn data(&self) -> &[u8] {
        self.map.as_slice()
    }

    /// actual bytes per row (may exceed width * bpp due to alignment padding)
    pub fn stride(&self) -> usize {
        self.stride
    }

    pub fn timestamp_ns(&self) -> Option<u64> {
        self.timestamp_ns
    }
}

pub struct EncodedFrame {
    map: gst::MappedBuffer<gst::buffer::Readable>,
    timestamp_ns: Option<u64>,
}

impl EncodedFrame {
    pub fn data(&self) -> &[u8] {
        self.map.as_slice()
    }

    pub fn timestamp_ns(&self) -> Option<u64> {
        self.timestamp_ns
    }
}

fn encoded_frame_from_sample(sample: gst::Sample) -> Option<EncodedFrame> {
    let buffer_ref = sample.buffer()?;
    let ntp = ntp_caps();
    let timestamp_ns = buffer_ref
        .iter_meta::<gst::ReferenceTimestampMeta>()
        .find(|meta| meta.reference().can_intersect(&ntp))
        .map(|meta| meta.timestamp().nseconds());
    let buffer = sample.buffer_owned()?;
    let map = buffer.into_mapped_buffer_readable().ok()?;
    Some(EncodedFrame { map, timestamp_ns })
}

fn frame_from_sample(sample: gst::Sample) -> Option<Frame> {
    let caps = sample.caps()?;
    let info = gst_video::VideoInfo::from_caps(caps).ok()?;
    let format = info.format_info().name().to_string();

    let buffer_ref = sample.buffer()?;
    let ntp = ntp_caps();
    let timestamp_ns = buffer_ref
        .iter_meta::<gst::ReferenceTimestampMeta>()
        .find(|meta| meta.reference().can_intersect(&ntp))
        .map(|meta| meta.timestamp().nseconds());

    let stride = info.stride()[0].max(0) as usize;
    let buffer = sample.buffer_owned()?;
    let map = buffer.into_mapped_buffer_readable().ok()?;
    Some(Frame {
        map,
        width: info.width(),
        height: info.height(),
        stride,
        format,
        timestamp_ns,
    })
}

/// Returns (pipeline, probe_bytes) so the byte counter can be reused after branch reconnect.
fn build_pipeline_ready<P: CreatePipeline>(
    src: &Src,
    sinks: &[Sink],
    opts: &StreamOptions,
    builder: &P,
) -> Result<(gst::Pipeline, Arc<AtomicU64>), VideoError> {
    let sink_desc: Vec<&str> = sinks
        .iter()
        .map(|s| match s {
            Sink::WHIP { endpoint, .. } => endpoint.as_str(),
            Sink::UdpRtp { .. } => "udp-rtp",
            Sink::UdpMpegTs { .. } => "udp-mpegts",
            Sink::File { location } => location.as_str(),
            Sink::Fake => "fake",
            Sink::Display => "display",
            Sink::App { .. } => "app",
            Sink::AppEncoded => "app-encoded",
        })
        .collect();
    let codec_desc = match opts.codec {
        Codec::H264 => h264_encoder_choice().to_string(),
        Codec::H265 => "x265enc".to_string(),
        Codec::AV1 => "rav1enc".to_string(),
    };
    info!(
        "[nominal-video] src={:?} sink={} codec={} profile={:?} bitrate={}kbps",
        src,
        sink_desc.join(", "),
        codec_desc,
        opts.encoder_profile,
        opts.bitrate,
    );

    let live = src.is_live();

    // split sinks into non-WHIP (passed to the builder) and WHIP (attached after).
    let non_whip: Vec<(usize, &Sink)> = sinks
        .iter()
        .enumerate()
        .filter(|(_, s)| !matches!(s, Sink::WHIP { .. }))
        .collect();
    let whip: Vec<(usize, &Sink)> = sinks
        .iter()
        .enumerate()
        .filter(|(_, s)| matches!(s, Sink::WHIP { .. }))
        .collect();

    let pipeline = builder.build(src, &non_whip, opts)?;

    // attach WHIP branches to whichever tee the builder left in the pipeline.
    for (i, sink) in &whip {
        let (tee, tee_level) = if let Some(t) = pipeline.by_name("tee_enc") {
            (t, Level::Encoded)
        } else if let Some(t) = pipeline.by_name("tee_raw") {
            (t, Level::Raw)
        } else {
            return Err(VideoError::Config(
                "no tee found in pipeline for WHIP branch".into(),
            ));
        };
        let branch = build_branch(sink, *i, tee_level, opts, live)
            .map_err(|e| VideoError::Config(format!("failed to build WHIP branch {i}: {e}")))?;
        let branch_elem = branch.upcast::<gst::Element>();
        pipeline
            .add(&branch_elem)
            .map_err(|e| VideoError::Config(format!("failed to add WHIP branch {i}: {e}")))?;
        link_tee_branch(&tee, &branch_elem)
            .map_err(|e| VideoError::Config(format!("failed to link WHIP branch {i}: {e}")))?;
    }

    gst::debug_bin_to_dot_file(
        &pipeline,
        gst::DebugGraphDetails::ALL,
        format!("pipeline-{}-NULL", src.tag()),
    );

    pipeline.set_state(gst::State::Playing).map_err(|_| {
        if let Some(bus) = pipeline.bus()
            && let Some(msg) = bus.timed_pop_filtered(
                gst::ClockTime::from_mseconds(100),
                &[gst::MessageType::Error],
            )
            && let gst::MessageView::Error(err) = msg.view()
        {
            return VideoError::Config(crate::bus::format_gst_error(err, &msg));
        }
        VideoError::StateChange(gst::StateChangeError)
    })?;

    // --- WHIP negotiation (per WHIP sink) ---
    for (i, sink) in &whip {
        if let Sink::WHIP {
            endpoint,
            token,
            stun_server,
            refresh,
        } = sink
        {
            let result = (|| -> Result<(), VideoError> {
                let name = webrtcbin_name(*i);
                let webrtcbin = pipeline.by_name(&name).ok_or_else(|| {
                    VideoError::Whip(format!("webrtcbin '{}' not found in pipeline", name))
                })?;

                let runtime = tokio::runtime::Runtime::new().map_err(|e| {
                    VideoError::Whip(format!("failed to create tokio runtime: {e}"))
                })?;

                runtime.block_on(negotiate_whip(
                    &webrtcbin,
                    endpoint,
                    token.as_deref(),
                    refresh.as_ref(),
                    stun_server.as_deref(),
                    opts.reconnect
                        .as_ref()
                        .map(|cfg| cfg.disconnect_grace)
                        .unwrap_or(std::time::Duration::from_secs(2)),
                ))?;

                Ok(())
            })();

            if let Err(e) = result {
                let _ = pipeline.set_state(gst::State::Null);
                return Err(e);
            }
        }
    }

    // source watchdog — skip for App/AppEncoded/AppImage sources (user-controlled)
    // and File sources (produce EOS naturally when the file ends; no stall to detect).
    // installed after WHIP negotiation so the pipeline is already playing when
    // the watchdog thread starts counting.
    let is_app_src = matches!(
        src,
        Src::App { .. } | Src::AppEncoded { .. } | Src::AppImage { .. } | Src::File { .. }
    );
    if !is_app_src
        && let Some(src_bin) = pipeline
            .by_name(crate::pipeline::SRC_BIN_NAME)
            .and_then(|e| e.downcast::<gst::Bin>().ok())
    {
        crate::pipeline::install_source_watchdog(
            &src_bin,
            &pipeline,
            std::time::Duration::from_secs(10),
        );
    }

    gst::debug_bin_to_dot_file(
        &pipeline,
        gst::DebugGraphDetails::ALL,
        format!("pipeline-{}-PLAYING", src.tag()),
    );

    // --- Probe-based byte counter on encoder (for stats) ---
    let probe_bytes: Arc<AtomicU64> = Arc::new(AtomicU64::new(0));
    if let Some(encoder) = pipeline.by_name(ENCODER_NAME) {
        let b = Arc::clone(&probe_bytes);
        if let Some(pad) = encoder.static_pad("src") {
            pad.add_probe(gst::PadProbeType::BUFFER, move |_, info| {
                if let Some(gst::PadProbeData::Buffer(buf)) = &info.data {
                    b.fetch_add(buf.size() as u64, Ordering::Relaxed);
                }
                gst::PadProbeReturn::Ok
            });
        }
    }

    // --- AIMD congestion control (first WHIP sink only) ---
    if opts.congestion_control
        && let Some((first_whip_idx, _)) = whip.first()
        && let name = webrtcbin_name(*first_whip_idx)
        && let Some(webrtcbin) = pipeline.by_name(&name)
    {
        spawn_whip_stats(
            &pipeline,
            webrtcbin,
            Arc::clone(&probe_bytes),
            opts.codec.clone(),
            opts.bitrate,
        );
    }

    Ok((pipeline, probe_bytes))
}

/// Spawn the WHIP stats + AIMD congestion control thread for a single webrtcbin.
/// Exits when the webrtcbin is removed from the pipeline or the pipeline stops.
fn spawn_whip_stats(
    pipeline: &gst::Pipeline,
    webrtcbin: gst::Element,
    probe_bytes: Arc<AtomicU64>,
    codec: crate::args::Codec,
    initial_kbps: u32,
) {
    let pipeline_weak = pipeline.downgrade();

    std::thread::spawn(move || {
        let mut prev_probe_bytes: u64 = 0;
        let mut prev_pli_count: u32 = 0;
        let mut current_kbps = initial_kbps;
        let mut last_decrease = std::time::Instant::now()
            .checked_sub(std::time::Duration::from_secs(10))
            .unwrap_or_else(std::time::Instant::now);

        loop {
            std::thread::sleep(std::time::Duration::from_secs(1));
            let Some(pipeline) = pipeline_weak.upgrade() else {
                info!("[WHIP stats] pipeline dropped, exiting");
                break;
            };
            if webrtcbin.parent().is_none() {
                info!("[WHIP stats] webrtcbin removed from pipeline, exiting");
                break;
            }
            if pipeline.current_state() < gst::State::Paused {
                info!(
                    "[WHIP stats] pipeline state {:?}, exiting",
                    pipeline.current_state()
                );
                break;
            };

            let bytes_now = probe_bytes.load(Ordering::Relaxed);
            let actual_kbps = bytes_now.saturating_sub(prev_probe_bytes) * 8 / 1000;
            prev_probe_bytes = bytes_now;

            let mut rtt_ms = 0.0f64;
            let mut jitter_ms = 0.0f64;
            let mut loss_pct = 0.0f64;
            let mut delta_pli: u32 = 0;
            let (tx, rx) = std::sync::mpsc::sync_channel(1);
            let promise = gst::Promise::with_change_func(move |reply| {
                if let Ok(Some(s)) = reply {
                    let _ = tx.send(s.to_owned());
                }
            });
            webrtcbin.emit_by_name::<()>("get-stats", &[&None::<gst::Pad>, &promise]);
            if let Ok(stats) = rx.recv_timeout(std::time::Duration::from_millis(500)) {
                let mut ri: Option<gst::Structure> = None;
                let mut ob: Option<gst::Structure> = None;
                for field in stats.fields() {
                    let Ok(entry) = stats.get::<gst::Structure>(field) else {
                        continue;
                    };
                    match entry.name().as_str() {
                        "remote-inbound-rtp" => ri = Some(entry),
                        "outbound-rtp" => ob = Some(entry),
                        _ => {}
                    }
                }
                if let Some(ob) = ob {
                    let pli_count = ob.get::<u32>("pli-count").unwrap_or(0);
                    delta_pli = pli_count.saturating_sub(prev_pli_count);
                    prev_pli_count = pli_count;

                    if let Some(ri) = ri {
                        rtt_ms = ri.get::<f64>("round-trip-time").unwrap_or(0.0) * 1000.0;
                        jitter_ms = ri.get::<f64>("jitter").unwrap_or(0.0) * 1000.0;
                        loss_pct = ri.get::<f64>("fraction-lost").unwrap_or(0.0) * 100.0;
                    }
                }
            } else {
                warn!("[WHIP stats] get-stats timed out, skipping AIMD");
                continue;
            }

            let new_kbps = if delta_pli > 0
                && loss_pct > 2.0
                && last_decrease.elapsed() >= std::time::Duration::from_secs(3)
            {
                let decreased = ((current_kbps as f64 * 0.85) as u32).max(250);
                last_decrease = std::time::Instant::now();
                info!(
                    "[AIMD] pli+{delta_pli} loss={loss_pct:.1}% → {current_kbps} → {decreased} kbps"
                );
                decreased
            } else if loss_pct > 5.0 && last_decrease.elapsed() >= std::time::Duration::from_secs(3)
            {
                let decreased = ((current_kbps as f64 * 0.85) as u32).max(250);
                last_decrease = std::time::Instant::now();
                info!("[AIMD] loss={loss_pct:.1}% → {current_kbps} → {decreased} kbps");
                decreased
            } else if loss_pct < 5.0 && delta_pli == 0 {
                (current_kbps + 100).min(initial_kbps)
            } else {
                current_kbps
            };

            if new_kbps != current_kbps {
                if let Some(encoder) = pipeline.by_name(ENCODER_NAME) {
                    let factory = encoder
                        .factory()
                        .map(|f| f.name().to_string())
                        .unwrap_or_default();
                    match codec {
                        crate::args::Codec::AV1 => {
                            encoder.set_property("target-bitrate", new_kbps as i32)
                        }
                        // openh264enc expects bps; x264enc and vtenc_h264 expect kbps.
                        crate::args::Codec::H264 if factory == "openh264enc" => {
                            encoder.set_property("bitrate", new_kbps.saturating_mul(1000));
                        }
                        _ => encoder.set_property("bitrate", new_kbps),
                    }
                }
                current_kbps = new_kbps;
            }

            debug!(
                "[WHIP] actual={actual_kbps}kbps target={current_kbps}kbps rtt={rtt_ms:.1}ms jitter={jitter_ms:.1}ms loss={loss_pct:.1}% pli+{delta_pli}",
            );
        }
    });
}

// ---------------------------------------------------------------------------
// Branch-level reconnect helper
// ---------------------------------------------------------------------------

/// Rebuild a single branch and attach it to the appropriate tee in the running pipeline.
fn reconnect_branch(
    pipeline: MutexGuard<'_, gst::Pipeline>,
    branch_idx: usize,
    sink: &Sink,
    opts: &StreamOptions,
    src_live: bool,
    probe_bytes: &Arc<AtomicU64>,
) -> Result<(), VideoError> {
    use crate::pipeline::build_branch;
    use crate::pipeline::link_tee_branch;
    use crate::pipeline::needs_encoding;

    // Find which tee to attach to.
    let tee_name = if needs_encoding(sink) {
        if pipeline.by_name("tee_enc").is_some() {
            "tee_enc"
        } else {
            "tee_raw"
        }
    } else {
        if pipeline.by_name("tee_raw").is_some() {
            "tee_raw"
        } else {
            "tee_enc"
        }
    };
    let tee = pipeline
        .by_name(tee_name)
        .ok_or_else(|| VideoError::Config(format!("tee '{}' not found in pipeline", tee_name)))?;
    let tee_level = if tee_name == "tee_raw" {
        crate::args::Level::Raw
    } else {
        crate::args::Level::Encoded
    };

    // Build the new branch.
    let branch = build_branch(sink, branch_idx, tee_level, opts, src_live)
        .map_err(|e| VideoError::Config(format!("failed to build branch: {e}")))?;
    let branch_elem = branch.upcast::<gst::Element>();

    // Add to pipeline, link to tee, sync state.
    pipeline
        .add(&branch_elem)
        .map_err(|e| VideoError::Config(format!("failed to add branch to pipeline: {e}")))?;
    link_tee_branch(&tee, &branch_elem)
        .map_err(|e| VideoError::Config(format!("failed to link branch to tee: {e}")))?;
    branch_elem
        .sync_state_with_parent()
        .map_err(|_| VideoError::Config("failed to sync branch state".into()))?;

    // WHIP sinks need ICE negotiation after the branch is playing.
    if let Sink::WHIP {
        endpoint,
        token,
        stun_server,
        refresh,
    } = sink
    {
        let name = webrtcbin_name(branch_idx);
        let webrtcbin = pipeline.by_name(&name).ok_or_else(|| {
            VideoError::Whip(format!("webrtcbin '{}' not found after rebuild", name))
        })?;

        // Keep stats attached to this pipeline even if another consumer replaces it.
        let parent = pipeline.clone();
        drop(pipeline);

        let runtime = tokio::runtime::Runtime::new()
            .map_err(|e| VideoError::Whip(format!("failed to create tokio runtime: {e}")))?;
        runtime.block_on(crate::whip::negotiate_whip(
            &webrtcbin,
            endpoint,
            token.as_deref(),
            refresh.as_ref(),
            stun_server.as_deref(),
            opts.reconnect
                .as_ref()
                .map(|cfg| cfg.disconnect_grace)
                .unwrap_or(std::time::Duration::from_secs(2)),
        ))?;

        // Restart stats/AIMD thread for the new webrtcbin.
        if opts.congestion_control {
            spawn_whip_stats(
                &parent,
                webrtcbin,
                Arc::clone(probe_bytes),
                opts.codec.clone(),
                opts.bitrate,
            );
        }
    }

    Ok(())
}

// ---------------------------------------------------------------------------
// Stream — public handle, optionally self-reconnecting
// ---------------------------------------------------------------------------

pub struct Stream<P: CreatePipeline = crate::pipeline::DefaultPipeline> {
    src: Src,
    sinks: Vec<Sink>,
    opts: StreamOptions,
    pipeline: Arc<Mutex<gst::Pipeline>>,
    probe_bytes: Arc<AtomicU64>,
    pub stopped: Arc<AtomicBool>,
    /// Stream-ending error raised off the run loop.
    fatal: FatalSlot,
    pipeline_builder: P,
    // Teardown waits for a replacement pipeline that may still be negotiating WHIP.
    rebuild_lock: Mutex<()>,
}

impl<P: CreatePipeline> Stream<P> {
    /// Start a single-sink stream.
    pub fn start(
        src: &Src,
        sink: &Sink,
        opts: StreamOptions,
        builder: P,
    ) -> Result<Self, VideoError> {
        gst::init()?;
        let sinks = vec![sink.clone()];
        let (pipeline, probe_bytes) = build_pipeline_ready(src, &sinks, &opts, &builder)?;
        Ok(Stream {
            src: src.clone(),
            sinks,
            opts,
            pipeline: Arc::new(Mutex::new(pipeline)),
            probe_bytes,
            stopped: Arc::new(AtomicBool::new(false)),
            fatal: FatalSlot::default(),
            pipeline_builder: builder,
            rebuild_lock: Mutex::new(()),
        })
    }

    /// Start a multi-sink stream (tee-based fan-out).
    pub fn start_multi(
        src: &Src,
        sinks: &[Sink],
        opts: StreamOptions,
        builder: P,
    ) -> Result<Self, VideoError> {
        // Validation.
        if sinks.is_empty() {
            return Err(VideoError::Config("sink list is empty".into()));
        }
        let app_count = sinks
            .iter()
            .filter(|s| matches!(s, Sink::App { .. }))
            .count();
        let app_enc_count = sinks
            .iter()
            .filter(|s| matches!(s, Sink::AppEncoded))
            .count();
        let display_count = sinks.iter().filter(|s| matches!(s, Sink::Display)).count();
        if app_count > 0 && app_enc_count > 0 {
            return Err(VideoError::Config(
                "cannot use both Sink::App and Sink::AppEncoded in multi-sink".into(),
            ));
        }
        if app_count + app_enc_count > 1 {
            return Err(VideoError::Config(
                "at most one Sink::App or Sink::AppEncoded allowed in multi-sink".into(),
            ));
        }
        if display_count > 1 {
            return Err(VideoError::Config(
                "at most one Sink::Display allowed in multi-sink".into(),
            ));
        }

        gst::init()?;
        let (pipeline, probe_bytes) = build_pipeline_ready(src, sinks, &opts, &builder)?;
        Ok(Stream {
            src: src.clone(),
            sinks: sinks.to_vec(),
            opts,
            pipeline: Arc::new(Mutex::new(pipeline)),
            probe_bytes,
            stopped: Arc::new(AtomicBool::new(false)),
            fatal: FatalSlot::default(),
            pipeline_builder: builder,
            rebuild_lock: Mutex::new(()),
        })
    }

    /// Tear down the current pipeline and build a fresh one.
    fn rebuild(&self, failed: &gst::Pipeline) -> Result<bool, VideoError> {
        let _rebuild = self.rebuild_lock.lock().unwrap();
        {
            let current = self.pipeline.lock().unwrap();
            // A queued error belongs to the pipeline it came from.
            if self.stopped.load(Ordering::Relaxed) || *current != *failed {
                return Ok(false);
            }
            let _ = current.set_state(gst::State::Null);
        }
        let (new_pipeline, new_probe_bytes) =
            build_pipeline_ready(&self.src, &self.sinks, &self.opts, &self.pipeline_builder)?;
        *self.pipeline.lock().unwrap() = new_pipeline;
        self.probe_bytes
            .store(new_probe_bytes.load(Ordering::Relaxed), Ordering::Relaxed);
        Ok(true)
    }

    // -----------------------------------------------------------------------
    // Run loop
    // -----------------------------------------------------------------------

    /// Block until the stream ends (EOS) or fails.
    ///
    /// With reconnect configured, errors trigger a rebuild instead of returning,
    /// except non-retryable ones (a WHIP 401/403), which are returned at once.
    /// An optional duration stops the run cleanly after that time (for testing).
    pub fn run(&self, duration: Option<std::time::Duration>) -> Result<(), VideoError> {
        let deadline = duration.map(|d| std::time::Instant::now() + d);

        loop {
            if self.stopped.load(Ordering::Relaxed) {
                return Ok(());
            }
            if let Some(e) = self.fatal.take() {
                return Err(e);
            }
            if let Some(d) = deadline
                && std::time::Instant::now() >= d
            {
                return Ok(());
            }

            std::thread::sleep(std::time::Duration::from_millis(10));

            match self.poll_and_recover()? {
                Some(BusOutcome::Warning(w)) => warn!("{w}"),
                Some(BusOutcome::Done | BusOutcome::IdleTimeout) => return Ok(()),
                _ => {}
            }
        }
    }

    /// Handle branch errors locally. A whole-pipeline error also drops the pending send.
    fn poll_and_recover(&self) -> Result<Option<BusOutcome>, VideoError> {
        let current = self.pipeline.lock().unwrap();
        let Some(msg) = current.bus().and_then(|bus| bus.pop()) else {
            return Ok(None);
        };
        let outcome = handle_message(&msg, &current);
        let Some(BusOutcome::Error(message, branch)) = &outcome else {
            return Ok(outcome);
        };
        let source = current.clone();
        if let Some(idx) = *branch
            && self.sinks.len() > 1
            && idx < self.sinks.len()
        {
            // A queued message from a detached branch must not remove its replacement.
            if msg.src().is_some_and(|src| !src.has_as_ancestor(&*current)) {
                return Ok(None);
            }
            crate::pipeline::remove_branch(&current, idx);
            drop(current);
            warn!("[stream] branch {idx} error, removed: {message}");
            if self.opts.reconnect.is_some() {
                self.spawn_branch_reconnect(source, idx);
            }
            return Ok(None);
        }

        drop(current);
        let Some(cfg) = &self.opts.reconnect else {
            return Err(VideoError::Pipeline(message.clone()));
        };
        error!("[stream] pipeline error: {message}");
        self.reconnect_loop(&source, cfg)?;
        Ok(outcome)
    }

    fn reconnect_loop(
        &self,
        failed: &gst::Pipeline,
        cfg: &crate::args::ReconnectOptions,
    ) -> Result<(), VideoError> {
        // Avoid the retry delay if recovery finished before we handled this message.
        if *self.pipeline.lock().unwrap() != *failed {
            return Ok(());
        }
        retry_reconnect(cfg, &self.stopped, "[stream]", || self.rebuild(failed))
    }

    // -----------------------------------------------------------------------
    // Branch-level reconnect (multi-sink only)
    // -----------------------------------------------------------------------

    /// Spawn a background thread that rebuilds a failed branch and reattaches
    /// it to the running pipeline's tee. Other branches are unaffected.
    fn spawn_branch_reconnect(&self, source: gst::Pipeline, branch_idx: usize) {
        let pipeline = Arc::clone(&self.pipeline);
        let stopped = Arc::clone(&self.stopped);
        let probe_bytes = Arc::clone(&self.probe_bytes);
        let sink = self.sinks[branch_idx].clone();
        let opts = self.opts.clone();
        let src_live = self.src.is_live();
        let cfg = self.opts.reconnect.clone().unwrap();
        let fatal = self.fatal.clone();

        std::thread::spawn(move || {
            let label = format!("[stream] branch {branch_idx}:");
            let result = retry_reconnect(&cfg, &stopped, &label, || {
                let current = pipeline.lock().unwrap();
                if *current != source {
                    return Ok(false);
                }
                reconnect_branch(current, branch_idx, &sink, &opts, src_live, &probe_bytes)
                    .inspect_err(|_| {
                        // Clean up the failed attempt.
                        let pl = pipeline.lock().unwrap();
                        if *pl == source {
                            crate::pipeline::remove_branch(&pl, branch_idx);
                        }
                    })?;
                Ok(true)
            });
            // Exhausting one branch leaves its siblings running. Rejected credentials
            // are stream-wide and must reach run() for the active pipeline.
            if let Err(error) = result
                && !error.is_retryable()
            {
                let current = pipeline.lock().unwrap();
                if *current == source {
                    fatal.record(error);
                }
            }
        });
    }

    /// locks the pipeline and calls `f` with the named element, returning its result.
    pub fn with_element<R, F: FnOnce(gst::Element) -> R>(&self, name: &str, f: F) -> Option<R> {
        let pipeline = self.pipeline.lock().ok()?;
        let el = pipeline.by_name(name)?;
        Some(f(el))
    }

    // -----------------------------------------------------------------------
    // Frame I/O
    // -----------------------------------------------------------------------

    /// returns true if the appsink has received EOS.
    pub fn is_eos(&self) -> bool {
        let Ok(pipeline) = self.pipeline.lock() else {
            return false;
        };
        pipeline
            .by_name(APPSINK_NAME)
            .and_then(|e| e.downcast::<gst_app::AppSink>().ok())
            .map(|s| s.is_eos())
            .unwrap_or(false)
    }

    /// Pull the next decoded video frame from the appsink.
    pub fn recv_frame(&self, timeout_ms: Option<u64>) -> Option<Frame> {
        let appsink = {
            let pipeline = self.pipeline.lock().unwrap();
            pipeline
                .by_name(APPSINK_NAME)?
                .downcast::<gst_app::AppSink>()
                .ok()?
        };
        let timeout = timeout_ms
            .map(|ms| gst::ClockTime::from_mseconds(ms))
            .unwrap_or(gst::ClockTime::from_seconds(1));
        let sample = appsink.try_pull_sample(timeout)?;
        frame_from_sample(sample)
    }

    /// Pull the next encoded video frame from the appsink_encoded.
    pub fn recv_encoded(&self, timeout_ms: Option<u64>) -> Option<EncodedFrame> {
        let appsink = {
            let pipeline = self.pipeline.lock().unwrap();
            pipeline
                .by_name(APPSINK_ENCODED_NAME)?
                .downcast::<gst_app::AppSink>()
                .ok()?
        };
        let timeout = timeout_ms
            .map(|ms| gst::ClockTime::from_mseconds(ms))
            .unwrap_or(gst::ClockTime::from_seconds(1));
        let sample = appsink.try_pull_sample(timeout)?;
        encoded_frame_from_sample(sample)
    }

    // A whole-pipeline error drops this buffer, even when reconnect succeeds.
    fn handle_pending_send_error(&self) -> bool {
        match self.poll_and_recover() {
            Ok(outcome) => matches!(outcome, Some(BusOutcome::Error(..))),
            Err(error) => {
                self.fatal.record(error);
                true
            }
        }
    }

    /// Push a raw video frame into the appsrc.
    pub fn send_frame(&self, data: impl AsRef<[u8]> + Send + 'static, pts_ns: Option<u64>) -> bool {
        if self.handle_pending_send_error() {
            return false;
        }

        let manual_pts = matches!(
            self.src,
            Src::App {
                auto_timestamp: false,
                ..
            }
        );

        let pipeline = self.pipeline.lock().unwrap();
        let Some(appsrc) = pipeline
            .by_name(APPSRC_NAME)
            .and_then(|e| e.downcast::<gst_app::AppSrc>().ok())
        else {
            return false;
        };

        let mut buffer = gst::Buffer::from_slice(data);

        let abs_ns = if manual_pts {
            Some(pts_ns.unwrap_or_else(|| {
                std::time::SystemTime::now()
                    .duration_since(std::time::UNIX_EPOCH)
                    .unwrap_or_default()
                    .as_nanos() as u64
            }))
        } else {
            pts_ns
        };

        let buf_ref = buffer.get_mut().unwrap();

        if let Some(abs_ns) = abs_ns {
            if manual_pts {
                buf_ref.set_pts(gst::ClockTime::from_nseconds(abs_ns));
            }
            gst::ReferenceTimestampMeta::add(
                buf_ref,
                &ntp_caps(),
                gst::ClockTime::from_nseconds(abs_ns),
                gst::ClockTime::NONE,
            );
        }

        appsrc.push_buffer(buffer).is_ok()
    }

    /// Push a pre-encoded buffer (H.264/H.265/AV1 AU) into the AppEncoded appsrc.
    pub fn send_encoded(
        &self,
        data: impl AsRef<[u8]> + Send + 'static,
        pts_ns: Option<u64>,
    ) -> bool {
        if self.handle_pending_send_error() {
            return false;
        }

        let pipeline = self.pipeline.lock().unwrap();
        let Some(appsrc) = pipeline
            .by_name(APPSRC_NAME)
            .and_then(|e| e.downcast::<gst_app::AppSrc>().ok())
        else {
            return false;
        };

        let mut buffer = gst::Buffer::from_slice(data);
        let buf_ref = buffer.get_mut().unwrap();

        let abs_ns = pts_ns.unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as u64
        });

        buf_ref.set_pts(gst::ClockTime::from_nseconds(abs_ns));
        gst::ReferenceTimestampMeta::add(
            buf_ref,
            &ntp_caps(),
            gst::ClockTime::from_nseconds(abs_ns),
            gst::ClockTime::NONE,
        );

        appsrc.push_buffer(buffer).is_ok()
    }

    // -----------------------------------------------------------------------
    // Control
    // -----------------------------------------------------------------------

    /// Stop the pipeline (set to Null).
    pub fn stop(&self) -> Result<(), VideoError> {
        let _rebuild = self.rebuild_lock.lock().unwrap();
        let pipeline = self.pipeline.lock().unwrap();
        let has_file = self.sinks.iter().any(|s| matches!(s, Sink::File { .. }));
        if has_file && pipeline.current_state() != gst::State::Null {
            pipeline.send_event(gst::event::Eos::new());

            if let Some(bus) = pipeline.bus() {
                let _ = bus
                    .timed_pop_filtered(gst::ClockTime::from_seconds(5), &[gst::MessageType::Eos]);
            }
        }
        pipeline.set_state(gst::State::Null)?;
        Ok(())
    }

    /// Non-blocking poll: returns the next significant bus event, or None.
    pub fn recv(&self) -> Option<BusOutcome> {
        let pipeline = self.pipeline.lock().unwrap();
        let msg = pipeline.bus()?.pop()?;
        handle_message(&msg, &pipeline)
    }
}

impl<P: CreatePipeline> Drop for Stream<P> {
    fn drop(&mut self) {
        let _ = self.stop();
    }
}
