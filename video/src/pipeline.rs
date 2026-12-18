use gstreamer as gst;
use gstreamer::prelude::*;
use gstreamer_app as gst_app;
use gstreamer_rtp as gst_rtp;
use log::info;
use log::warn;
use rand::Rng;

use crate::args::Codec;
use crate::args::Crop;
use crate::args::EncoderProfile;
use crate::args::FlipMode;
use crate::args::Level;
use crate::args::Sink;
use crate::args::Src;
use crate::args::StreamOptions;

// Element names shared across modules (stream.rs looks these up by name).
pub(crate) fn webrtcbin_name(branch_index: usize) -> String {
    format!("webrtcbin_{}", branch_index)
}
pub(crate) const APPSINK_NAME: &str = "appsink";
pub(crate) const APPSINK_ENCODED_NAME: &str = "appsink_encoded";
pub(crate) const APPSRC_NAME: &str = "appsrc";
pub(crate) const ENCODER_NAME: &str = "encoder";

pub const SRC_BIN_NAME: &str = "src_bin";

/// Default H.264 encoder is `x264enc` everywhere. If unavailable:
///   - macOS:   `vtenc_h264` (VideoToolbox)
///   - Windows: `mfh264enc` (Media Foundation), then `openh264enc`
///   - Linux:   `openh264enc`
///
/// Override with `NOMINAL_H264_ENCODER=x264|videotoolbox|mfh264|openh264`.
pub fn h264_encoder_choice() -> &'static str {
    let _ = gst::init();
    if let Ok(v) = std::env::var("NOMINAL_H264_ENCODER") {
        match v.as_str() {
            "x264" => return "x264",
            "videotoolbox" => return "videotoolbox",
            "mfh264" => return "mfh264",
            "openh264" => return "openh264",
            other => warn!("[H264] ignoring unknown NOMINAL_H264_ENCODER={other:?}"),
        }
    }
    let has = |n: &str| gst::ElementFactory::find(n).is_some();
    if has("x264enc") {
        "x264"
    } else if cfg!(target_os = "macos") && has("vtenc_h264") {
        info!("[H264] x264enc not found, using vtenc_h264 (VideoToolbox)");
        "videotoolbox"
    } else if cfg!(target_os = "windows") && has("mfh264enc") {
        info!("[H264] x264enc not found, using mfh264enc (Media Foundation)");
        "mfh264"
    } else if has("openh264enc") {
        info!("[H264] x264enc not found, using openh264enc");
        "openh264"
    } else {
        warn!("[H264] no H.264 encoder available; pipeline construction will fail");
        "x264"
    }
}

fn make_encoder(
    encoder: &Codec,
    bitrate: u32,
    profile: &EncoderProfile,
) -> Result<gst::Element, gst::glib::BoolError> {
    match encoder {
        Codec::H264 => match h264_encoder_choice() {
            "videotoolbox" => {
                let (realtime, drl) = match profile {
                    EncoderProfile::LowLatency => (true, format!("{},1.0", bitrate)),
                    EncoderProfile::Balanced => (true, format!("{},2.0", bitrate)),
                    EncoderProfile::HighQuality => (false, format!("{},4.0", bitrate * 3 / 2)),
                };
                gst::ElementFactory::make("vtenc_h264")
                    .name(ENCODER_NAME)
                    .property("bitrate", bitrate)
                    .property("realtime", realtime)
                    .property("allow-frame-reordering", false)
                    .property_from_str("rate-control", "cbr")
                    .property("data-rate-limits", &drl)
                    .build()
            }
            "mfh264" => {
                let (low_latency, quality_vs_speed, ref_frames) = match profile {
                    EncoderProfile::LowLatency => (true, 0u32, 1u32),
                    EncoderProfile::Balanced => (false, 50u32, 2u32),
                    EncoderProfile::HighQuality => (false, 100u32, 4u32),
                };
                gst::ElementFactory::make("mfh264enc")
                    .name(ENCODER_NAME)
                    .property("bitrate", bitrate)
                    .property("low-latency", low_latency)
                    .property("bframes", 0u32)
                    .property("quality-vs-speed", quality_vs_speed)
                    .property("ref", ref_frames)
                    .property_from_str("rc-mode", "cbr")
                    .build()
            }
            // openh264enc takes bps, not kbps — mirror this in stream.rs AIMD setter.
            "openh264" => {
                let complexity = match profile {
                    EncoderProfile::LowLatency => "low",
                    EncoderProfile::Balanced => "medium",
                    EncoderProfile::HighQuality => "high",
                };
                let deblocking = match profile {
                    EncoderProfile::LowLatency => "off",
                    _ => "on",
                };
                let frame_skip = *profile == EncoderProfile::LowLatency;
                gst::ElementFactory::make("openh264enc")
                    .name(ENCODER_NAME)
                    .property("bitrate", bitrate.saturating_mul(1000))
                    .property_from_str("complexity", complexity)
                    .property_from_str("rate-control", "bitrate")
                    .property_from_str("deblocking", deblocking)
                    .property("enable-frame-skip", frame_skip)
                    .property("multi-thread", 0u32)
                    .build()
            }
            _ => {
                let mut builder = gst::ElementFactory::make("x264enc")
                    .name(ENCODER_NAME)
                    .property("bitrate", bitrate);
                match profile {
                    EncoderProfile::LowLatency => {
                        builder = builder
                            .property_from_str("speed-preset", "ultrafast")
                            .property_from_str("tune", "zerolatency")
                            .property_from_str("me", "dia")
                            .property("subme", 1u32)
                            .property("bframes", 0u32)
                            .property("rc-lookahead", 0i32)
                            .property("sync-lookahead", 0i32)
                            .property("sliced-threads", true);
                    }
                    EncoderProfile::Balanced => {
                        builder = builder
                            .property_from_str("speed-preset", "medium")
                            .property_from_str("me", "umh")
                            .property_from_str("analyse", "i4x4+i8x8+p8x8")
                            .property("subme", 8u32)
                            .property("dct8x8", true)
                            .property("bframes", 0u32)
                            .property("rc-lookahead", 20i32);
                    }
                    EncoderProfile::HighQuality => {
                        builder = builder
                            .property_from_str("speed-preset", "slow")
                            .property_from_str("me", "umh")
                            .property_from_str("analyse", "i4x4+i8x8+p8x8+p4x4")
                            .property("subme", 10u32)
                            .property("dct8x8", true)
                            .property("bframes", 0u32)
                            .property("rc-lookahead", 40i32);
                    }
                }
                builder.build()
            }
        },
        Codec::H265 => gst::ElementFactory::make("x265enc")
            .name(ENCODER_NAME)
            .property_from_str("speed-preset", "ultrafast")
            .property("bitrate", bitrate)
            .property_from_str("tune", "zerolatency")
            .build(),
        Codec::AV1 => gst::ElementFactory::make("rav1enc")
            .name(ENCODER_NAME)
            .property("speed-preset", 6u32)
            .property("quantizer", 100u32)
            .property("tiles", 8u32)
            .build(),
    }
}

fn make_decoder(codec: &Codec) -> Result<gst::Element, gst::glib::BoolError> {
    let name = match codec {
        Codec::H264 => "avdec_h264",
        _ => codec.decoder(),
    };
    gst::ElementFactory::make(name).build()
}

fn make_depayloader(codec: &Codec) -> Result<gst::Element, gst::glib::BoolError> {
    let depayloader = gst::ElementFactory::make(codec.depayloader()).build()?;
    // Disable auto-header-extension so rtphdrextntp64 doesn't conflict with
    // our read_ntp64_from_rtp which reads the extension manually.
    if depayloader.has_property("auto-header-extension", None) {
        depayloader.set_property("auto-header-extension", false);
    }
    Ok(depayloader)
}

fn make_parser(codec: &Codec) -> Result<gst::Element, gst::glib::BoolError> {
    let mut b = gst::ElementFactory::make(codec.parser());
    if matches!(codec, Codec::H264 | Codec::H265) {
        b = b.property("config-interval", -1i32);
    }
    b.build()
}

/// Post a bus error if no buffers flow from the src bin for `timeout`.
/// Only starts counting after the first buffer is seen.
/// Skipped for App and File sources (user-controlled / natural EOS).
pub fn install_source_watchdog(
    src_bin: &gst::Bin,
    pipeline: &gst::Pipeline,
    timeout: std::time::Duration,
) {
    use std::sync::Arc;
    use std::sync::atomic::AtomicU64;
    use std::sync::atomic::Ordering;

    let ghost_pad = src_bin.static_pad("src").unwrap();
    let now = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_secs();
    let last_seen = Arc::new(AtomicU64::new(now));
    let last_seen_probe = last_seen.clone();

    ghost_pad.add_probe(gst::PadProbeType::BUFFER, move |_pad, _info| {
        let now = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_secs();
        last_seen_probe.store(now, Ordering::Relaxed);
        gst::PadProbeReturn::Ok
    });

    let pipeline_weak = pipeline.downgrade();
    let timeout_secs = timeout.as_secs();

    std::thread::spawn(move || {
        loop {
            std::thread::sleep(std::time::Duration::from_secs(1));

            let Some(pipeline) = pipeline_weak.upgrade() else {
                break;
            };
            if pipeline.current_state() < gst::State::Paused {
                break;
            };

            let last = last_seen.load(Ordering::Relaxed);

            let now = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_secs();

            if now.saturating_sub(last) > timeout_secs {
                warn!("No data from source for {timeout_secs}s");
                let _ = pipeline.post_message(
                    gst::message::Error::builder(
                        gst::LibraryError::Failed,
                        "Source timed out — no data received",
                    )
                    .src(&pipeline)
                    .build(),
                );
                break;
            }
        }
    });
}

/// Create a ghost pad named after its direction ("src" or "sink").
///
/// gstreamer-rs 0.24's `GhostPad::with_target` did this automatically;
/// 0.20 requires an explicit name.
fn ghost_pad(target: &gst::Pad) -> Result<gst::GhostPad, gst::glib::BoolError> {
    let name = match target.direction() {
        gst::PadDirection::Src => "src",
        gst::PadDirection::Sink => "sink",
        _ => "ghost",
    };
    gst::GhostPad::with_target(Some(name), target)
}

/// Log once when the first buffer flows out of an element's src pad.
fn log_first_buffer(element: &gst::Element, tag: &'static str, message: &'static str) {
    let pad = element.static_pad("src").unwrap();
    pad.add_probe(
        gst::PadProbeType::BUFFER | gst::PadProbeType::BUFFER_LIST,
        move |_pad, _info| {
            info!("[{tag} src] {message}");
            gst::PadProbeReturn::Remove
        },
    );
}

/// Log once when the first buffer arrives at an element's sink pad.
fn log_first_buffer_sink(element: &gst::Element, tag: &'static str, message: &'static str) {
    let pad = element.static_pad("sink").unwrap();
    pad.add_probe(
        gst::PadProbeType::BUFFER | gst::PadProbeType::BUFFER_LIST,
        move |_pad, _info| {
            info!("[{tag} sink] {message}");
            gst::PadProbeReturn::Remove
        },
    );
}

fn make_payloader(codec: &Codec) -> Result<gst::Element, gst::glib::BoolError> {
    let payloader = gst::ElementFactory::make(codec.payloader()).build()?;
    payloader.set_property("pt", 96u32);
    // Disable auto-header-extension so rtphdrextntp64 doesn't write
    // relative running-time values that would conflict with our probe.
    if payloader.has_property("auto-header-extension", None) {
        payloader.set_property("auto-header-extension", false);
    }

    // Ensure parameter sets are periodically sent for codec joinability in WebRTC.
    if payloader.has_property("config-interval", None) {
        payloader.set_property("config-interval", -1i32);
    }
    if matches!(codec, Codec::H264) && payloader.has_property("aggregate-mode", None) {
        payloader.set_property_from_str("aggregate-mode", "zero-latency");
    }

    Ok(payloader)
}

/// Use a realtime wall-clock so RTP timestamps match NTP, which is
/// required for WHIP/WebRTC receivers to sync audio and video.
fn make_pipeline(live: bool) -> gst::Pipeline {
    let pipeline = gst::Pipeline::builder().name("pipeline").build();
    if live {
        // Live sources (camera, test, UDP, RTSP, app) produce frames whose PTS equals
        // wall-clock time because do-timestamp=true runs against a realtime clock.
        // Setting base_time=0 means scheduled_time = PTS + 0 = wall-clock_time, which
        // matches the current clock, so frames flow immediately with correct pacing.
        let clock = gst::SystemClock::obtain();
        clock.set_property("clock-type", gst::ClockType::Realtime);
        pipeline.use_clock(Some(&clock));
        pipeline.set_base_time(gst::ClockTime::ZERO);
        pipeline.set_start_time(gst::ClockTime::NONE);
    }
    // Non-live sources (file, images) use standard GStreamer behavior: monotonic clock,
    // base_time set automatically to current clock time on PLAYING transition. Container
    // PTS (0, 33ms, 66ms…) then schedules frames correctly relative to that base.
    pipeline
}

fn make_webrtcbin(name: &str) -> Result<gst::Element, gst::glib::BoolError> {
    let webrtcbin = gst::ElementFactory::make("webrtcbin")
        .property("name", name)
        .property_from_str("bundle-policy", "max-bundle")
        .property_from_str("latency", "20")
        .build()?;

    // webrtcbin contains an internal rtpbin. Configure it before Playing so
    // that session timeout signal handlers are connected with the right settings:
    //   rtcp-sync-send-time=false — our pipeline uses a realtime clock already.
    //   autoremove=false          — prevents sender SSRC from being reaped when
    //                               the remote (MediaMTX) is slow to send RTCP RR.
    //                               Must be set before Playing; after that, session
    //                               signal handlers are already connected.
    let mut iter = webrtcbin
        .downcast_ref::<gst::Bin>()
        .unwrap()
        .iterate_elements();
    while let Ok(Some(elem)) = iter.next() {
        if elem.factory().is_some_and(|f| f.name() == "rtpbin") {
            elem.set_property("rtcp-sync-send-time", false);
            elem.set_property("autoremove", false);
            break;
        }
    }

    Ok(webrtcbin)
}

fn make_rtp_capsfilter(codec: &Codec) -> Result<gst::Element, gst::glib::BoolError> {
    let capsfilter = gst::ElementFactory::make("capsfilter")
        .name("video_rtp_filter")
        .build()?;
    let caps = gst::Caps::builder("application/x-rtp")
        .field("media", "video")
        .field("encoding-name", codec.encoding_name())
        .field("clock-rate", 90000i32)
        .field("payload", 96)
        // Do NOT declare extmap-1 here: rtpbin's auto-header-extension
        // would intercept and overwrite the extension with its own values.
        // Our write_ntp64_to_rtp/read_ntp64_from_rtp
        // handle the extension as raw bytes instead.
        .build();
    capsfilter.set_property("caps", &caps);
    Ok(capsfilter)
}

/// NTP reference caps used for ReferenceTimestampMeta.
fn ntp_caps() -> gst::Caps {
    gst::Caps::builder("timestamp/x-ntp").build()
}

/// Convert nanoseconds since Unix epoch to NTP-64 fixed-point format.
/// Upper 32 bits = seconds, lower 32 bits = fractional second.
fn ns_to_ntp64(ns: u64) -> [u8; 8] {
    let seconds = (ns / 1_000_000_000) as u32;
    let frac_ns = ns % 1_000_000_000;
    let frac = (frac_ns << 32) / 1_000_000_000;
    let mut bytes = [0u8; 8];
    bytes[..4].copy_from_slice(&seconds.to_be_bytes());
    bytes[4..].copy_from_slice(&(frac as u32).to_be_bytes());
    bytes
}

/// Inverse of ns_to_ntp64.
fn ntp64_to_ns(bytes: &[u8]) -> u64 {
    let seconds = u32::from_be_bytes([bytes[0], bytes[1], bytes[2], bytes[3]]);
    let frac = u32::from_be_bytes([bytes[4], bytes[5], bytes[6], bytes[7]]);
    let ns_from_frac = ((frac as u64) * 1_000_000_000) >> 32;
    (seconds as u64) * 1_000_000_000 + ns_from_frac
}

/// Preserve ReferenceTimestampMeta across an element's sink/src boundary.
///
/// Most GStreamer elements don't copy ReferenceTimestampMeta to output buffers.
/// We capture all metas on the sink pad and re-attach them on the src pad.
fn forward_timestamp_meta(element: &gst::Element) {
    use std::sync::Mutex;

    let last_metas = std::sync::Arc::new(Mutex::new(Vec::<(gst::Caps, u64)>::new()));

    // Sink probe: capture all ReferenceTimestampMeta entries.
    // Some elements (e.g. timeoverlay) use "video_sink" instead of "sink".
    let sink_pad = element
        .static_pad("sink")
        .or_else(|| element.static_pad("video_sink"))
        .unwrap();
    let last_sink = last_metas.clone();
    sink_pad.add_probe(gst::PadProbeType::BUFFER, move |_pad, info| {
        if let Some(gst::PadProbeData::Buffer(ref buffer)) = info.data {
            let metas: Vec<(gst::Caps, u64)> = buffer
                .iter_meta::<gst::ReferenceTimestampMeta>()
                .map(|m| (m.reference().to_owned(), m.timestamp().nseconds()))
                .collect();
            *last_sink.lock().unwrap() = metas;
        }
        gst::PadProbeReturn::Ok
    });

    // Src probe: re-attach all captured metas to the output buffer.
    let src_pad = element.static_pad("src").unwrap();
    src_pad.add_probe(gst::PadProbeType::BUFFER, move |_pad, info| {
        if let Some(gst::PadProbeData::Buffer(ref mut buffer)) = info.data {
            let metas = last_metas.lock().unwrap();
            if !metas.is_empty() {
                let buf_ref = buffer.make_mut();
                for (caps, ts_ns) in metas.iter() {
                    gst::ReferenceTimestampMeta::add(
                        buf_ref,
                        caps,
                        gst::ClockTime::from_nseconds(*ts_ns),
                        gst::ClockTime::NONE,
                    );
                }
            }
        }
        gst::PadProbeReturn::Ok
    });
}

/// Write ReferenceTimestampMeta as the NTP-64 RTP header extension (send side).
///
/// The payloader does not copy metas from its input (NAL units) to its
/// output (RTP packets), so we capture the absolute timestamp on the sink
/// pad and write it to the NTP-64 extension on the src pad.
///
/// Falls back to wall-clock time when no meta is present.
fn write_ntp64_to_rtp(payloader: &gst::Element, set_pts: bool) {
    use std::sync::Mutex;

    let last_abs_ns = std::sync::Arc::new(Mutex::new(None::<u64>));
    let ntp = ntp_caps();

    // Sink pad: capture absolute timestamp from the incoming NAL unit.
    let sink_pad = payloader.static_pad("sink").unwrap();
    let last_sink = last_abs_ns.clone();
    let ntp_sink = ntp.clone();
    sink_pad.add_probe(gst::PadProbeType::BUFFER, move |_pad, info| {
        if let Some(gst::PadProbeData::Buffer(ref mut buffer)) = info.data {
            let abs_ns = buffer
                .iter_meta::<gst::ReferenceTimestampMeta>()
                .find(|m| m.reference().can_intersect(&ntp_sink))
                .map(|m| m.timestamp().nseconds());
            *last_sink.lock().unwrap() = abs_ns;
            // For live sources (camera, RTSP, test), set PTS to the wall-clock
            // timestamp so the realtime clock can pace frames and RTCP SR NTP
            // timestamps are correct. For non-live sources (file, images), leave
            // the container PTS intact so the pipeline clock paces at the right rate.
            if set_pts && let Some(abs_ns) = abs_ns {
                buffer
                    .make_mut()
                    .set_pts(gst::ClockTime::from_nseconds(abs_ns));
            }
        }
        gst::PadProbeReturn::Ok
    });

    // Src pad: write the captured timestamp as the NTP-64 extension in the
    // outgoing RTP packet.  Falls back to wall clock if no meta was seen.
    let src_pad = payloader.static_pad("src").unwrap();
    src_pad.add_probe(gst::PadProbeType::BUFFER, move |_pad, info| {
        let buffer = match info.data {
            Some(gst::PadProbeData::Buffer(ref mut b)) => b,
            _ => return gst::PadProbeReturn::Ok,
        };

        let abs_ns = last_abs_ns.lock().unwrap().unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as u64
        });

        let ntp64 = ns_to_ntp64(abs_ns);
        let buf_ref = buffer.make_mut();
        if let Ok(mut rtp) = gst_rtp::RTPBuffer::from_buffer_writable(buf_ref) {
            rtp.remove_extension_data();
            let _ = rtp.add_extension_onebyte_header(1, &ntp64);
        }

        gst::PadProbeReturn::Ok
    });
}

/// Read the NTP-64 RTP header extension and attach it as ReferenceTimestampMeta (receive side).
///
/// Counterpart to `write_ntp64_to_rtp` on the send side.
/// Falls back to wall-clock time if no extension is present.
fn read_ntp64_from_rtp(element: &gst::Element) {
    let src_pad = element.static_pad("src").unwrap();
    let ntp = ntp_caps();
    src_pad.add_probe(gst::PadProbeType::BUFFER, move |_pad, info| {
        let buffer = match info.data {
            Some(gst::PadProbeData::Buffer(ref mut b)) => b,
            _ => return gst::PadProbeReturn::Ok,
        };

        // Read the NTP-64 one-byte header extension (immutable borrow, dropped before make_mut).
        let ntp_ns = {
            if let Ok(rtp) = gst_rtp::RTPBuffer::from_buffer_readable(buffer) {
                rtp.extension_onebyte_header(1, 0).and_then(|data| {
                    if data.len() >= 8 {
                        Some(ntp64_to_ns(data))
                    } else {
                        None
                    }
                })
            } else {
                None
            }
        };

        let abs_ns = ntp_ns.unwrap_or_else(|| {
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as u64
        });

        let buf_ref = buffer.make_mut();
        gst::ReferenceTimestampMeta::add(
            buf_ref,
            &ntp,
            gst::ClockTime::from_nseconds(abs_ns),
            gst::ClockTime::NONE,
        );

        gst::PadProbeReturn::Ok
    });
}

/// Stamp wall-clock time as ReferenceTimestampMeta if no timestamp is present.
///
/// Used as a fallback for sources (e.g. RTSP without RTCP SR, UDP without NTP-64)
/// to guarantee every buffer has an absolute timestamp.
fn stamp_wall_clock_if_missing(element: &gst::Element, warn: bool) {
    use std::sync::Arc;
    use std::sync::atomic::AtomicBool;
    use std::sync::atomic::Ordering;

    let src_pad = element.static_pad("src").unwrap();
    let ntp = ntp_caps();
    let warned = Arc::new(AtomicBool::new(false));
    src_pad.add_probe(gst::PadProbeType::BUFFER, move |_pad, info| {
        let buffer = match info.data {
            Some(gst::PadProbeData::Buffer(ref mut b)) => b,
            _ => return gst::PadProbeReturn::Ok,
        };
        let has_meta = buffer
            .iter_meta::<gst::ReferenceTimestampMeta>()
            .any(|m| m.reference().can_intersect(&ntp));
        if !has_meta {
            if warn && !warned.swap(true, Ordering::Relaxed) {
                warn!(
                    "send_frame called without timestamp_ns — \
                     falling back to wall clock. Pass timestamp_ns to send_frame \
                     for accurate timestamps."
                );
            }
            let now_ns = std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap_or_default()
                .as_nanos() as u64;
            let buf_ref = buffer.make_mut();
            gst::ReferenceTimestampMeta::add(
                buf_ref,
                &ntp,
                gst::ClockTime::from_nseconds(now_ns),
                gst::ClockTime::NONE,
            );
        }
        gst::PadProbeReturn::Ok
    });
}

/// Stamp `start_ns + buffer.pts()` as ReferenceTimestampMeta if no timestamp is present.
///
/// Used for File/Images sources when the caller supplies an explicit epoch.
fn stamp_start_ns_if_missing(element: &gst::Element, start_ns: u64) {
    let src_pad = element.static_pad("src").unwrap();
    let ntp = ntp_caps();
    src_pad.add_probe(gst::PadProbeType::BUFFER, move |_pad, info| {
        let buffer = match info.data {
            Some(gst::PadProbeData::Buffer(ref mut b)) => b,
            _ => return gst::PadProbeReturn::Ok,
        };
        let has_meta = buffer
            .iter_meta::<gst::ReferenceTimestampMeta>()
            .any(|m| m.reference().can_intersect(&ntp));
        if !has_meta {
            let pts_ns = buffer.pts().map(|p| p.nseconds()).unwrap_or(0);
            let abs_ns = start_ns + pts_ns;
            let buf_ref = buffer.make_mut();
            gst::ReferenceTimestampMeta::add(
                buf_ref,
                &ntp,
                gst::ClockTime::from_nseconds(abs_ns),
                gst::ClockTime::NONE,
            );
        }
        gst::PadProbeReturn::Ok
    });
}

/// Pace a non-live source to play at real-time speed.
///
/// GStreamer distributes `base_time` to child elements only when going to
/// PLAYING, but `GstBaseSrc` (filesrc, multifilesrc) starts its push-task in
/// PAUSED.  At that point every child sees `base_time = 0`, so
/// `clocksync`/`udpsink.sync=true` computes `scheduled_time = 0 + pts`, and
/// the monotonic system clock (~5000 s uptime) is always in the future of that
/// — every buffer releases immediately.
///
/// This probe side-steps GStreamer's clock entirely: on the first buffer it
/// records `(Instant::now(), pts)` as the origin, then for every subsequent
/// buffer it sleeps until `origin_instant + (pts - origin_pts)`.
fn realtime_pace_probe(element: &gst::Element) {
    use std::sync::Mutex;

    let state: std::sync::Arc<Mutex<Option<(std::time::Instant, u64)>>> =
        std::sync::Arc::new(Mutex::new(None));

    let src_pad = element.static_pad("src").unwrap();
    src_pad.add_probe(gst::PadProbeType::BUFFER, move |_pad, info| {
        let buffer = match info.data {
            Some(gst::PadProbeData::Buffer(ref b)) => b,
            _ => return gst::PadProbeReturn::Ok,
        };
        let Some(pts) = buffer.pts() else {
            return gst::PadProbeReturn::Ok;
        };
        let pts_ns = pts.nseconds();

        let sleep_ns = {
            let mut guard = state.lock().unwrap();
            match *guard {
                None => {
                    *guard = Some((std::time::Instant::now(), pts_ns));
                    None
                }
                Some((origin, origin_pts)) => {
                    let elapsed_ns = origin.elapsed().as_nanos() as u64;
                    let target_ns = pts_ns.saturating_sub(origin_pts);
                    target_ns.checked_sub(elapsed_ns)
                }
            }
        }; // lock released before sleep

        if let Some(ns) = sleep_ns
            && ns > 0
        {
            std::thread::sleep(std::time::Duration::from_nanos(ns));
        }

        gst::PadProbeReturn::Ok
    });
}

/// Stamp capture time as ReferenceTimestampMeta from the buffer's PTS.
///
/// With base_time=0 and a realtime pipeline clock, PTS == wall-clock nanoseconds
/// at capture. This makes it available downstream as an absolute timestamp.
fn stamp_capture_time(element: &gst::Element) {
    let src_pad = element.static_pad("src").unwrap();
    let ntp = ntp_caps();
    src_pad.add_probe(gst::PadProbeType::BUFFER, move |_pad, info| {
        let buffer = match info.data {
            Some(gst::PadProbeData::Buffer(ref mut b)) => b,
            _ => return gst::PadProbeReturn::Ok,
        };
        if let Some(pts) = buffer.pts() {
            let buf_ref = buffer.make_mut();
            gst::ReferenceTimestampMeta::add(buf_ref, &ntp, pts, gst::ClockTime::NONE);
        }
        gst::PadProbeReturn::Ok
    });
}

// ---------------------------------------------------------------------------
// Bin builders
// ---------------------------------------------------------------------------

fn build_src_bin(src: &Src, codec: &Codec) -> Result<gst::Bin, gst::glib::BoolError> {
    match src {
        Src::Test => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();

            let source = gst::ElementFactory::make("videotestsrc")
                .property_from_str("is-live", "true")
                .property_from_str("do-timestamp", "true")
                .build()?;
            let stream_id: u32 = rand::rng().random_range(1000..9999);
            let timeoverlay = gst::ElementFactory::make("timeoverlay")
                .property("text", format!("Stream #{}", stream_id))
                .property_from_str("time-mode", "3")
                .build()?;
            let queue = gst::ElementFactory::make("queue")
                .property_from_str("leaky", "2")
                .property("max-size-buffers", 1u32)
                .build()?;

            bin.add_many(&[&source, &timeoverlay, &queue])?;
            gst::Element::link_many(&[&source, &timeoverlay, &queue])?;

            stamp_capture_time(&queue);
            let ghost_src = ghost_pad(&queue.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;
            Ok(bin)
        }

        Src::Camera {
            device_index,
            resolution,
        } => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();

            #[cfg(target_os = "linux")]
            let source = gst::ElementFactory::make("v4l2src")
                .property("device", format!("/dev/video{}", device_index))
                .build()?;
            #[cfg(target_os = "macos")]
            let source = gst::ElementFactory::make("avfvideosrc")
                .property("device-index", *device_index as i32)
                .build()?;
            #[cfg(target_os = "windows")]
            let source = gst::ElementFactory::make("mfvideosrc")
                .property("device-index", *device_index as i32)
                .build()?;

            let queue = gst::ElementFactory::make("queue")
                .property_from_str("leaky", "2")
                .property("max-size-buffers", 1u32)
                .build()?;

            if let Some(res) = resolution {
                let videoscale = gst::ElementFactory::make("videoscale").build()?;
                let caps = gst::Caps::builder("video/x-raw")
                    .field("width", res.width as i32)
                    .field("height", res.height as i32)
                    .build();
                let capsfilter = gst::ElementFactory::make("capsfilter")
                    .property("caps", &caps)
                    .build()?;
                bin.add_many(&[&source, &videoscale, &capsfilter, &queue])?;
                gst::Element::link_many(&[&source, &videoscale, &capsfilter, &queue])?;
            } else {
                bin.add_many(&[&source, &queue])?;
                source.link(&queue)?;
            }

            stamp_capture_time(&queue);
            let ghost_src = ghost_pad(&queue.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;
            Ok(bin)
        }

        Src::GstDevice { device, resolution } => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();
            let source = device.create_element(None)?;
            let queue = gst::ElementFactory::make("queue")
                .property_from_str("leaky", "2")
                .property("max-size-buffers", 1u32)
                .build()?;
            if let Some(res) = resolution {
                let videoscale = gst::ElementFactory::make("videoscale").build()?;
                let caps = gst::Caps::builder("video/x-raw")
                    .field("width", res.width as i32)
                    .field("height", res.height as i32)
                    .build();
                let capsfilter = gst::ElementFactory::make("capsfilter")
                    .property("caps", &caps)
                    .build()?;
                bin.add_many(&[&source, &videoscale, &capsfilter, &queue])?;
                gst::Element::link_many(&[&source, &videoscale, &capsfilter, &queue])?;
            } else {
                bin.add_many(&[&source, &queue])?;
                source.link(&queue)?;
            }
            stamp_capture_time(&queue);
            let ghost_src = ghost_pad(&queue.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;
            Ok(bin)
        }

        Src::Display { monitor_index } => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();

            #[cfg(target_os = "macos")]
            let source = gst::ElementFactory::make("avfvideosrc")
                .property("device-index", *monitor_index as i32)
                .property("capture-screen", true)
                .property("capture-screen-cursor", true)
                .build()?;
            #[cfg(target_os = "linux")]
            let source = {
                if std::env::var("XDG_SESSION_TYPE").as_deref() != Ok("x11") {
                    return Err(gst::glib::bool_error!(
                        "screen capture requires an X11 session — Wayland is not yet supported"
                    ));
                }
                let _ = monitor_index; // ximagesrc captures the full virtual screen
                gst::ElementFactory::make("ximagesrc")
                    .property("do-timestamp", true)
                    .build()?
            };
            #[cfg(target_os = "windows")]
            let source = gst::ElementFactory::make("d3d11screencapturesrc")
                .property("monitor-index", *monitor_index as i32)
                .property("show-cursor", true)
                .build()?;

            let videoconvert = gst::ElementFactory::make("videoconvert")
                .property("n-threads", 2u32)
                .build()?;
            let queue = gst::ElementFactory::make("queue")
                .property_from_str("leaky", "2")
                .property("max-size-buffers", 1u32)
                .build()?;

            bin.add_many(&[&source, &videoconvert, &queue])?;
            gst::Element::link_many(&[&source, &videoconvert, &queue])?;

            stamp_capture_time(&queue);
            let ghost_src = ghost_pad(&queue.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;
            Ok(bin)
        }

        Src::RTSP { url } => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();

            let rtspsrc = gst::ElementFactory::make("rtspsrc")
                .property("location", url)
                .property("latency", 50u32)
                .property("drop-on-latency", true)
                .build()?;

            // Enable absolute timestamp preservation on the internal rtpbin.
            // Works with both NTP header extensions and RTCP sender reports.
            rtspsrc.connect("new-manager", false, |values| {
                let manager = values[1].get::<gst::Element>().unwrap();
                if manager.has_property("add-reference-timestamp-meta", None) {
                    manager.set_property("add-reference-timestamp-meta", true);
                }
                None
            });
            let queue = gst::ElementFactory::make("queue").build()?;
            let depayloader = make_depayloader(codec)?;
            forward_timestamp_meta(&depayloader);
            let parser = make_parser(codec)?;
            forward_timestamp_meta(&parser);
            stamp_wall_clock_if_missing(&parser, false);

            bin.add_many(&[&rtspsrc, &queue, &depayloader, &parser])?;
            gst::Element::link_many(&[&queue, &depayloader, &parser])?;

            // Ghost the parser's src pad (always pad — exists before data flows)
            let ghost_src = ghost_pad(&parser.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;

            // rtspsrc creates pads dynamically after RTSP DESCRIBE/SETUP.
            // We match on the video pad with the expected codec and link it
            // to our depayloader chain. The AtomicBool ensures we only link once.
            let queue_weak = queue.downgrade();
            let expected_encoding = codec.encoding_name().to_string();
            let linked = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let linked_for_pad_added = linked.clone();
            rtspsrc.connect_pad_added(move |_, src_pad| {
                if linked_for_pad_added.load(std::sync::atomic::Ordering::SeqCst) {
                    return;
                }
                let Some(queue) = queue_weak.upgrade() else {
                    return;
                };

                let caps = src_pad
                    .current_caps()
                    .or_else(|| Some(src_pad.query_caps(None)));
                let Some(caps) = caps else {
                    warn!("Ignoring RTSP pad with no caps");
                    return;
                };
                if !caps.is_fixed() {
                    return;
                }
                let Some(s) = caps.structure(0) else {
                    warn!("Ignoring RTSP pad with empty caps");
                    return;
                };
                if s.name() != "application/x-rtp" {
                    return;
                }
                let media = s.get::<&str>("media").ok();
                let encoding = s.get::<&str>("encoding-name").ok();
                if media != Some("video") {
                    return;
                }
                if encoding != Some(expected_encoding.as_str()) {
                    warn!(
                        "Ignoring RTSP pad with encoding {encoding:?}, expected {expected_encoding}"
                    );
                    return;
                }

                let sink_pad = queue.static_pad("sink").expect("Queue has no sink pad");
                if !src_pad.is_linked() && src_pad.can_link(&sink_pad) {
                    if let Err(err) = src_pad.link(&sink_pad) {
                        warn!("Failed to link RTSP source pad: {err}");
                    } else {
                        linked_for_pad_added.store(true, std::sync::atomic::Ordering::SeqCst);
                        info!("[RTSP] Source connected");
                    }
                }
            });

            let queue_weak = queue.downgrade();
            let linked_for_pad_removed = linked.clone();
            rtspsrc.connect_pad_removed(move |_, src_pad| {
                let Some(queue) = queue_weak.upgrade() else {
                    return;
                };
                if !linked_for_pad_removed.load(std::sync::atomic::Ordering::SeqCst) {
                    return;
                }
                if let Some(sink_pad) = queue.static_pad("sink") {
                    let _ = src_pad.unlink(&sink_pad);
                }
                linked_for_pad_removed.store(false, std::sync::atomic::Ordering::SeqCst);
            });

            Ok(bin)
        }

        Src::UdpMpegTs { port } => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();

            let caps = gst::Caps::builder("video/mpegts")
                .field("systemstream", true)
                .build();
            let udpsrc = gst::ElementFactory::make("udpsrc")
                .property("port", *port as i32)
                .property("caps", &caps)
                .property("do-timestamp", true)
                .property("buffer-size", 2_097_152i32)
                .build()?;
            let tsdemux = gst::ElementFactory::make("tsdemux").build()?;
            let parser = make_parser(codec)?;
            stamp_wall_clock_if_missing(&parser, false);

            bin.add_many(&[&udpsrc, &tsdemux, &parser])?;
            udpsrc.link(&tsdemux)?;

            // tsdemux has dynamic src pads
            let parser_weak = parser.downgrade();
            tsdemux.connect_pad_added(move |_demux, src_pad| {
                let Some(parser) = parser_weak.upgrade() else {
                    return;
                };
                let sink_pad = parser.static_pad("sink").unwrap();
                if sink_pad.is_linked() {
                    return;
                }
                let _ = src_pad.link(&sink_pad);
            });

            let ghost_src = ghost_pad(&parser.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;

            Ok(bin)
        }

        Src::UdpRtp { port } => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();

            let caps = gst::Caps::builder("application/x-rtp")
                .field("media", "video")
                .field("encoding-name", codec.encoding_name())
                .field("clock-rate", 90000i32)
                .build();
            let udpsrc = gst::ElementFactory::make("udpsrc")
                .property("port", *port as i32)
                .property("caps", &caps)
                .property("do-timestamp", true)
                .property("buffer-size", 2_097_152i32)
                .build()?;
            let queue = gst::ElementFactory::make("queue").build()?;
            let jitterbuffer = gst::ElementFactory::make("rtpjitterbuffer")
                .property("latency", 10u32)
                .property("drop-on-latency", true)
                .build()?;
            read_ntp64_from_rtp(&jitterbuffer);
            let depayloader = make_depayloader(codec)?;
            forward_timestamp_meta(&depayloader);
            let parser = make_parser(codec)?;
            forward_timestamp_meta(&parser);
            stamp_wall_clock_if_missing(&parser, false);

            bin.add_many(&[&udpsrc, &queue, &jitterbuffer, &depayloader, &parser])?;
            gst::Element::link_many(&[&udpsrc, &queue, &jitterbuffer, &depayloader, &parser])?;

            let ghost_src = ghost_pad(&parser.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;

            Ok(bin)
        }

        Src::App {
            width,
            height,
            format,
            auto_timestamp,
        } => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();

            let caps = gst::Caps::builder("video/x-raw")
                .field("format", format.as_str())
                .field("width", *width as i32)
                .field("height", *height as i32)
                .build();
            let appsrc = gst_app::AppSrc::builder()
                .name(APPSRC_NAME)
                .caps(&caps)
                .format(gst::Format::Time)
                .is_live(*auto_timestamp)
                .do_timestamp(*auto_timestamp)
                .build();
            let appsrc_elem = appsrc.upcast::<gst::Element>();

            // Live: drop old frames to prevent latency buildup.
            // Offline: backpressure, process every frame.
            let queue = if *auto_timestamp {
                gst::ElementFactory::make("queue")
                    .property_from_str("leaky", "2")
                    .property("max-size-buffers", 1u32)
                    .build()?
            } else {
                gst::ElementFactory::make("queue").build()?
            };

            bin.add_many(&[&appsrc_elem, &queue])?;
            appsrc_elem.link(&queue)?;

            if *auto_timestamp {
                stamp_wall_clock_if_missing(&queue, true);
            }

            let ghost_src = ghost_pad(&queue.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;
            Ok(bin)
        }

        Src::AppImage { format } => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();

            let caps_name = format.caps_name();
            let decoder = format.decoder();

            let appsrc = gst_app::AppSrc::builder()
                .name(APPSRC_NAME)
                .caps(&gst::Caps::new_empty_simple(caps_name))
                .format(gst::Format::Time)
                .is_live(true)
                .do_timestamp(true)
                .build();
            let appsrc_elem = appsrc.upcast::<gst::Element>();

            let decoder = gst::ElementFactory::make(decoder).build()?;
            let queue = gst::ElementFactory::make("queue")
                .property_from_str("leaky", "2")
                .property("max-size-buffers", 1u32)
                .build()?;

            bin.add_many(&[&appsrc_elem, &decoder, &queue])?;
            gst::Element::link_many(&[&appsrc_elem, &decoder, &queue])?;

            stamp_wall_clock_if_missing(&queue, true);

            let ghost_src = ghost_pad(&queue.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;
            Ok(bin)
        }

        Src::AppEncoded { codec } => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();

            let caps = gst::Caps::builder(codec.caps_name())
                .field("stream-format", "byte-stream")
                .field("alignment", "au")
                .build();
            let appsrc = gst_app::AppSrc::builder()
                .name(APPSRC_NAME)
                .caps(&caps)
                .format(gst::Format::Time)
                .is_live(true)
                .build();
            let appsrc_elem = appsrc.upcast::<gst::Element>();

            let parser = make_parser(codec)?;

            let queue = gst::ElementFactory::make("queue")
                .property_from_str("leaky", "2")
                .property("max-size-buffers", 1u32)
                .build()?;

            bin.add_many(&[&appsrc_elem, &parser, &queue])?;
            gst::Element::link_many(&[&appsrc_elem, &parser, &queue])?;

            let ghost_src = ghost_pad(&queue.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;
            Ok(bin)
        }

        Src::Custom { description } => {
            let bin = gst::parse_bin_from_description(description, false).map_err(|e| {
                gst::glib::bool_error!("Failed to parse pipeline description: {}", e)
            })?;

            // Walk the bin to find the last parser element (e.g. h264parse).
            // We prefer the one with an unlinked src pad — that's the terminal
            // element we ghost-pad to expose the bin's output.
            let parser_elem = {
                let mut found = None;
                let mut iter = bin.iterate_elements();
                while let Ok(Some(elem)) = iter.next() {
                    if let Some(factory) = elem.factory()
                        && factory.name().ends_with("parse")
                    {
                        if elem.static_pad("src").is_some_and(|p| !p.is_linked()) {
                            found = Some(elem);
                            break;
                        }
                        if found.is_none() {
                            found = Some(elem);
                        }
                    }
                }
                found.ok_or_else(|| {
                    gst::glib::bool_error!(
                        "No parser found in pipeline description — make sure it ends with e.g. h264parse"
                    )
                })?
            };

            let src_pad = parser_elem
                .static_pad("src")
                .ok_or_else(|| gst::glib::bool_error!("Parser has no src pad"))?;
            let ghost_src = ghost_pad(&src_pad)?;
            bin.add_pad(&ghost_src)?;

            Ok(bin)
        }

        Src::File { location, start_ns } => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();

            let filesrc = gst::ElementFactory::make("filesrc")
                .property("location", location.as_str())
                .build()?;
            let parsebin = gst::ElementFactory::make("parsebin").build()?;
            let parser = make_parser(codec)?;
            let decoder = make_decoder(codec)?;
            let convert = gst::ElementFactory::make("videoconvert").build()?;
            match start_ns {
                Some(start) => stamp_start_ns_if_missing(&convert, *start),
                None => stamp_wall_clock_if_missing(&convert, false),
            }
            realtime_pace_probe(&convert);

            bin.add_many(&[&filesrc, &parsebin, &parser, &decoder, &convert])?;
            parser.link(&decoder)?;
            decoder.link(&convert)?;
            filesrc.link(&parsebin)?;

            // parsebin has dynamic pads — link to our parser when the
            // matching video pad appears. The extra parser (e.g. h264parse)
            // converts between stream formats (avc → byte-stream) for
            // decoders that only accept one format.
            let parser_weak = parser.downgrade();
            let expected_caps_name = codec.caps_name().to_string();
            let linked = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
            let linked_clone = linked.clone();
            parsebin.connect_pad_added(move |_, src_pad| {
                if linked_clone.swap(true, std::sync::atomic::Ordering::SeqCst) {
                    return;
                }
                let Some(parser) = parser_weak.upgrade() else {
                    return;
                };
                let caps = src_pad
                    .current_caps()
                    .or_else(|| Some(src_pad.query_caps(None)));
                let Some(caps) = caps else { return };
                let Some(s) = caps.structure(0) else { return };
                if s.name() != expected_caps_name.as_str() {
                    linked_clone.store(false, std::sync::atomic::Ordering::SeqCst);
                    return;
                }
                let sink_pad = parser.static_pad("sink").expect("Parser has no sink pad");
                if let Err(err) = src_pad.link(&sink_pad) {
                    warn!("Failed to link file source pad: {err}");
                    linked_clone.store(false, std::sync::atomic::Ordering::SeqCst);
                }
            });

            let ghost_src = ghost_pad(&convert.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;

            Ok(bin)
        }

        Src::Images {
            path,
            fps,
            start_ns,
        } => {
            let bin = gst::Bin::builder().name(SRC_BIN_NAME).build();

            // Collect and sort image files from the directory.
            let mut files: Vec<std::path::PathBuf> = std::fs::read_dir(path)
                .map_err(|e| gst::glib::bool_error!("Cannot read image directory: {}", e))?
                .filter_map(|entry| entry.ok().map(|e| e.path()))
                .filter(|p| {
                    matches!(
                        p.extension()
                            .and_then(|e| e.to_str())
                            .map(|e| e.to_ascii_lowercase())
                            .as_deref(),
                        Some("png" | "jpg" | "jpeg")
                    )
                })
                .collect();
            files.sort();

            if files.is_empty() {
                return Err(gst::glib::bool_error!(
                    "No PNG or JPEG images found in directory: {}",
                    path
                ));
            }

            // Detect decoder from the first file's extension.
            let ext_str = files[0]
                .extension()
                .and_then(|e| e.to_str())
                .map(|e| e.to_ascii_lowercase())
                .unwrap_or_else(|| "png".to_string());
            let decoder_name = if ext_str == "png" {
                "pngdec"
            } else {
                "jpegdec"
            };

            // multifilesrc only supports a sprintf-style location pattern, not an
            // arbitrary file list. Create a temp dir with sequential symlinks so we
            // can hand it "%010d.png" and have it enumerate our sorted files.
            let tmp = std::env::temp_dir().join(format!("nv_imgdir_{:x}", rand::random::<u64>()));
            std::fs::create_dir(&tmp)
                .map_err(|e| gst::glib::bool_error!("Failed to create temp dir: {}", e))?;
            for (i, file) in files.iter().enumerate() {
                let abs = if file.is_absolute() {
                    file.clone()
                } else {
                    std::env::current_dir()
                        .map_err(|e| gst::glib::bool_error!("current_dir: {}", e))?
                        .join(file)
                };
                let dst = tmp.join(format!("{:010}.{}", i, ext_str));
                std::fs::hard_link(&abs, &dst)
                    .map_err(|e| gst::glib::bool_error!("hard_link failed: {}", e))?;
            }
            let location = tmp.join(format!("%010d.{}", ext_str));
            let stop = (files.len() as i32) - 1;

            let multifilesrc = gst::ElementFactory::make("multifilesrc")
                .property("location", location.to_str().unwrap())
                .property("start-index", 0i32)
                .property("stop-index", stop)
                .build()?;

            // multifilesrc pushes raw file bytes with PTS=NONE. Inject sequential
            // timestamps so videorate and realtime_pace_probe have values to work with.
            {
                let frame_dur = 1_000_000_000u64 / (*fps).max(1) as u64;
                let count = std::sync::Arc::new(std::sync::atomic::AtomicU64::new(0));
                multifilesrc.static_pad("src").unwrap().add_probe(
                    gst::PadProbeType::BUFFER,
                    move |_pad, info| {
                        let n = count.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                        if let Some(gst::PadProbeData::Buffer(ref mut buf)) = info.data {
                            buf.make_mut()
                                .set_pts(gst::ClockTime::from_nseconds(n * frame_dur));
                            buf.make_mut()
                                .set_duration(gst::ClockTime::from_nseconds(frame_dur));
                        }
                        gst::PadProbeReturn::Ok
                    },
                );
            }

            let decoder = gst::ElementFactory::make(decoder_name).build()?;
            let convert = gst::ElementFactory::make("videoconvert").build()?;
            let videorate = gst::ElementFactory::make("videorate")
                .property_from_str("skip-to-first", "true")
                .build()?;
            let capsfilter = {
                let caps = gst::Caps::builder("video/x-raw")
                    .field("framerate", gst::Fraction::new(*fps as i32, 1))
                    .build();
                gst::ElementFactory::make("capsfilter")
                    .property("caps", &caps)
                    .build()?
            };
            match start_ns {
                Some(start) => stamp_start_ns_if_missing(&capsfilter, *start),
                None => stamp_wall_clock_if_missing(&capsfilter, false),
            }
            realtime_pace_probe(&capsfilter);

            // Remove temp symlink dir when the stream reaches EOS.
            let tmp_cleanup = tmp.clone();
            capsfilter.static_pad("src").unwrap().add_probe(
                gst::PadProbeType::EVENT_DOWNSTREAM,
                move |_, info| {
                    if let Some(gst::PadProbeData::Event(ref e)) = info.data
                        && e.type_() == gst::EventType::Eos
                    {
                        let _ = std::fs::remove_dir_all(&tmp_cleanup);
                        return gst::PadProbeReturn::Remove;
                    }
                    gst::PadProbeReturn::Ok
                },
            );

            bin.add_many(&[&multifilesrc, &decoder, &convert, &videorate, &capsfilter])?;
            gst::Element::link_many(&[&multifilesrc, &decoder, &convert, &videorate, &capsfilter])?;

            let ghost_src = ghost_pad(&capsfilter.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;

            Ok(bin)
        }
    }
}

fn build_sink_bin(
    sink: &Sink,
    codec: &Codec,
    live: bool,
    branch_index: usize,
) -> Result<gst::Bin, gst::glib::BoolError> {
    let bin_name = format!("sink_bin_{}", branch_index);
    let bin = gst::Bin::builder().name(&bin_name).build();

    match sink {
        Sink::WHIP { .. } => {
            let capsfilter = make_rtp_capsfilter(codec)?;
            let webrtcbin = make_webrtcbin(&webrtcbin_name(branch_index))?;
            bin.add_many(&[&capsfilter, &webrtcbin])?;
            capsfilter.link(&webrtcbin)?;

            let ghost_sink = ghost_pad(&capsfilter.static_pad("sink").unwrap())?;
            bin.add_pad(&ghost_sink)?;
        }
        Sink::UdpMpegTs { host, port } => {
            let mpegtsmux = gst::ElementFactory::make("mpegtsmux")
                .property("alignment", 7i32)
                .build()?;
            let udpsink = gst::ElementFactory::make("udpsink")
                .property("host", host.as_str())
                .property("port", *port as i32)
                .property("sync", false)
                .build()?;
            log_first_buffer_sink(&udpsink, "UDP", "Streaming");

            bin.add_many(&[&mpegtsmux, &udpsink])?;
            mpegtsmux.link(&udpsink)?;

            let mux_sink_pad = mpegtsmux.request_pad_simple("sink_%d").unwrap();
            let ghost_sink = ghost_pad(&mux_sink_pad)?;
            bin.add_pad(&ghost_sink)?;
        }
        Sink::UdpRtp { host, port } => {
            let capsfilter = make_rtp_capsfilter(codec)?;

            if !live {
                // For non-live sources (file, images), bypass rtpbin entirely.
                //
                // rtpbin in send mode strips GStreamer buffer timestamps on its output
                // pad (send_rtp_src_0), so any sync element placed after it (clocksync,
                // udpsink sync=true) receives PTS=None and releases frames immediately.
                // Placing sync elements before rtpbin doesn't help either, because
                // rtpbin has internal queues that decouple the backpressure.
                //
                // Solution: clocksync in the src_bin paces buffers against the
                // pipeline's monotonic clock before they reach udpsink.  udpsink
                // itself has sync=false — it sends each buffer as soon as it
                // arrives (already timed by clocksync upstream).
                let udpsink = gst::ElementFactory::make("udpsink")
                    .property("host", host.as_str())
                    .property("port", *port as i32)
                    .property("sync", false)
                    .build()?;
                log_first_buffer_sink(&udpsink, "UDP", "Streaming");

                bin.add_many(&[&capsfilter, &udpsink])?;
                capsfilter.link(&udpsink)?;
            } else {
                let rtpbin = gst::ElementFactory::make("rtpbin")
                    .name("udp_rtpbin")
                    .property("rtcp-sync-send-time", false)
                    .property_from_str("ntp-time-source", "unix")
                    .build()?;

                let rtp_udpsink = gst::ElementFactory::make("udpsink")
                    .property("host", host.as_str())
                    .property("port", *port as i32)
                    .property("sync", false)
                    .property("async", false)
                    .build()?;
                log_first_buffer_sink(&rtp_udpsink, "UDP", "Streaming");

                let rtcp_udpsink = gst::ElementFactory::make("udpsink")
                    .property("host", host.as_str())
                    .property("port", (*port + 1) as i32)
                    .property("sync", false)
                    .property("async", false)
                    .build()?;

                bin.add_many(&[&capsfilter, &rtpbin, &rtp_udpsink, &rtcp_udpsink])?;

                let send_rtp_sink = rtpbin.request_pad_simple("send_rtp_sink_0").unwrap();
                capsfilter
                    .static_pad("src")
                    .unwrap()
                    .link(&send_rtp_sink)
                    .unwrap();

                let send_rtp_src = rtpbin.static_pad("send_rtp_src_0").unwrap();
                send_rtp_src
                    .link(&rtp_udpsink.static_pad("sink").unwrap())
                    .unwrap();

                let send_rtcp_src = rtpbin.request_pad_simple("send_rtcp_src_0").unwrap();
                send_rtcp_src
                    .link(&rtcp_udpsink.static_pad("sink").unwrap())
                    .unwrap();
            }

            let ghost_sink = ghost_pad(&capsfilter.static_pad("sink").unwrap())?;
            bin.add_pad(&ghost_sink)?;
        }
        Sink::Fake => {
            let fakesink = gst::ElementFactory::make("fakesink")
                .property("sync", false)
                .build()?;
            bin.add(&fakesink)?;

            let ghost_sink = ghost_pad(&fakesink.static_pad("sink").unwrap())?;
            bin.add_pad(&ghost_sink)?;
        }
        Sink::File { location } => {
            let qtmux = gst::ElementFactory::make("qtmux").build()?;
            bin.add(&qtmux)?;

            let filesink = gst::ElementFactory::make("filesink")
                .property("location", location.as_str())
                .build()?;
            bin.add(&filesink)?;

            qtmux.link(&filesink)?;

            let mux_sink_pad = qtmux.request_pad_simple("video_%u").unwrap();

            // Set creation-time from the first buffer's ReferenceTimestampMeta.
            // Works for all sources: File/Images use start_ns+pts, App uses the
            // first send_frame timestamp, live sources use capture time.
            // Probe runs before qtmux sees the buffer, so the property is set
            // before the muxer writes the moov atom.
            if qtmux.has_property("creation-time", None) {
                let qtmux_weak = qtmux.downgrade();
                let ntp = ntp_caps();
                mux_sink_pad.add_probe(gst::PadProbeType::BUFFER, move |_pad, info| {
                    let Some(qtmux) = qtmux_weak.upgrade() else {
                        return gst::PadProbeReturn::Remove;
                    };
                    if let Some(gst::PadProbeData::Buffer(ref buffer)) = info.data {
                        let abs_ns = buffer
                            .iter_meta::<gst::ReferenceTimestampMeta>()
                            .find(|m| m.reference().can_intersect(&ntp))
                            .map(|m| m.timestamp().nseconds());
                        if let Some(ns) = abs_ns {
                            let secs = (ns / 1_000_000_000) as i64;
                            if let Ok(dt) = gst::DateTime::from_unix_epoch_utc(secs) {
                                qtmux.set_property("creation-time", dt);
                            }
                        }
                    }
                    gst::PadProbeReturn::Remove
                });
            }

            let ghost_sink = ghost_pad(&mux_sink_pad)?;
            bin.add_pad(&ghost_sink)?;
        }
        Sink::Display => {
            let convert = gst::ElementFactory::make("videoconvert").build()?;
            let sink = gst::ElementFactory::make("autovideosink").build()?;
            // For live sources (camera, UDP, RTSP, test) the buffer PTS equals
            // wall-clock time (~56 years in ns). After decode+convert the buffer
            // is ~60ms "late", which exceeds autovideosink's max-lateness=20ms
            // and causes QoS frame drops. sync=false disables clock gating so
            // every frame is displayed as soon as it arrives.
            // For non-live sources (file, images) we keep sync=true so the
            // pipeline clock naturally paces playback at the correct speed.
            if live {
                sink.set_property("sync", false);
            }
            bin.add_many(&[&convert, &sink])?;
            convert.link(&sink)?;

            let ghost_sink = ghost_pad(&convert.static_pad("sink").unwrap())?;
            bin.add_pad(&ghost_sink)?;
        }
        Sink::App { format } => {
            let convert = gst::ElementFactory::make("videoconvert").build()?;
            forward_timestamp_meta(&convert);
            stamp_wall_clock_if_missing(&convert, false);
            let caps = gst::Caps::builder("video/x-raw")
                .field("format", format.as_str())
                .build();
            let appsink = gst_app::AppSink::builder()
                .name(APPSINK_NAME)
                .caps(&caps)
                .sync(false)
                .max_buffers(1)
                .drop(true)
                .build();
            let appsink_elem = appsink.upcast::<gst::Element>();
            bin.add_many(&[&convert, &appsink_elem])?;
            convert.link(&appsink_elem)?;

            let ghost_sink = ghost_pad(&convert.static_pad("sink").unwrap())?;
            bin.add_pad(&ghost_sink)?;
        }
        Sink::AppEncoded => {
            // Force byte-stream output so Src::AppEncoded consumers (which declare
            // stream-format=byte-stream) receive data in the expected format.
            // Without this, h264parse/h265parse defaults to AVC format (from x264enc),
            // which the consumer's h264parse misreads as byte-stream → no data flows.
            let caps = gst::Caps::builder(codec.caps_name())
                .field("stream-format", "byte-stream")
                .field("alignment", "au")
                .build();
            let appsink = gst_app::AppSink::builder()
                .name(APPSINK_ENCODED_NAME)
                .caps(&caps)
                .sync(false)
                .max_buffers(0)
                .drop(false)
                .build();
            let appsink_elem = appsink.upcast::<gst::Element>();
            bin.add(&appsink_elem)?;

            let ghost_sink = ghost_pad(&appsink_elem.static_pad("sink").unwrap())?;
            bin.add_pad(&ghost_sink)?;
        }
    }

    Ok(bin)
}

/// Push a timestamp overlay element onto `elements` if overlay is enabled.
/// Displays the original source timestamp as "source ts: HH:MM:SS.fff".
fn add_overlay(
    elements: &mut Vec<gst::Element>,
    overlay: bool,
) -> Result<(), gst::glib::BoolError> {
    if !overlay {
        return Ok(());
    }

    // "reference-timestamp" time-mode was added in GStreamer 1.22.
    // On older versions (e.g. Ubuntu 22.04 ships 1.20), fall back to
    // "running-time" which shows pipeline-relative time instead of
    // wall-clock source timestamps.
    let ts_overlay = gst::ElementFactory::make("timeoverlay").build()?;
    let has_ref_ts = ts_overlay
        .find_property("time-mode")
        .and_then(|prop| gst::glib::EnumClass::new(prop.value_type()))
        .map(|enum_class| enum_class.value_by_nick("reference-timestamp").is_some())
        .unwrap_or(false);

    if has_ref_ts {
        ts_overlay.set_property_from_str("time-mode", "reference-timestamp");
        ts_overlay.set_property("reference-timestamp-caps", ntp_caps());
        ts_overlay.set_property("show-times-as-dates", true);
        ts_overlay.set_property("datetime-format", "source ts: %H:%M:%S.%f");
        ts_overlay.set_property(
            "datetime-epoch",
            gst::glib::DateTime::from_unix_utc(0).expect("valid unix epoch"),
        );
    } else {
        warn!("overlay: GStreamer too old for reference-timestamp mode, using running-time");
        ts_overlay.set_property_from_str("time-mode", "running-time");
    }

    ts_overlay.set_property("font-desc", "Sans Bold 18");
    ts_overlay.set_property("ypad", 10i32);
    forward_timestamp_meta(&ts_overlay);
    elements.push(ts_overlay);
    Ok(())
}

fn add_crop(elements: &mut Vec<gst::Element>, crop: &Crop) -> Result<(), gst::glib::BoolError> {
    let videocrop = gst::ElementFactory::make("videocrop").build()?;
    forward_timestamp_meta(&videocrop);
    videocrop.set_property("top", crop.top as i32);
    videocrop.set_property("bottom", crop.bottom as i32);
    videocrop.set_property("left", crop.left as i32);
    videocrop.set_property("right", crop.right as i32);
    elements.push(videocrop);
    Ok(())
}

fn add_fps(elements: &mut Vec<gst::Element>, fps: u32) -> Result<(), gst::glib::BoolError> {
    let videorate = gst::ElementFactory::make("videorate")
        .property_from_str("skip-to-first", "true")
        .build()?;
    forward_timestamp_meta(&videorate);
    let capsfilter = gst::ElementFactory::make("capsfilter").build()?;
    let caps = gst::Caps::builder("video/x-raw")
        .field("framerate", gst::Fraction::new(fps as i32, 1))
        .build();
    capsfilter.set_property("caps", &caps);
    elements.push(videorate);
    elements.push(capsfilter);
    Ok(())
}

fn add_flip(elements: &mut Vec<gst::Element>, flip: &FlipMode) -> Result<(), gst::glib::BoolError> {
    let videoflip = gst::ElementFactory::make("videoflip").build()?;
    forward_timestamp_meta(&videoflip);
    let method = match flip {
        FlipMode::Horizontal => "horizontal-flip",
        FlipMode::Vertical => "vertical-flip",
        FlipMode::Rotate90 => "clockwise",
        FlipMode::Rotate180 => "rotate-180",
        FlipMode::Rotate270 => "counterclockwise",
    };
    videoflip.set_property_from_str("method", method);
    elements.push(videoflip);
    Ok(())
}

/// Bridge between source and sink when they operate at different levels.
/// Levels: Raw (decoded pixels) → Encoded (compressed) → Rtp (payloaded).
fn build_convert_bin(
    src_level: Level,
    sink_level: Level,
    opts: &StreamOptions,
    live: bool,
) -> Result<Option<gst::Bin>, gst::glib::BoolError> {
    match (src_level, sink_level) {
        (Level::Raw, Level::Rtp) | (Level::Raw, Level::Encoded) => {
            let bin = gst::Bin::builder().build();

            let convert = gst::ElementFactory::make("videoconvert")
                .property("n-threads", 2u32)
                .build()?;
            forward_timestamp_meta(&convert);
            // Restrict to planar 4:2:0 formats so encoders don't negotiate 4:4:4
            // (e.g. RGB) which H.264 baseline profile rejects. Allow both I420
            // and NV12 so GStreamer can negotiate correctly with either x264enc
            // (prefers I420) or mfh264enc (requires NV12).
            let yuv420_filter = gst::ElementFactory::make("capsfilter").build()?;
            let yuv420_caps = gst::Caps::builder("video/x-raw")
                .field("format", gst::List::new(["I420", "NV12"]))
                .build();
            yuv420_filter.set_property("caps", &yuv420_caps);

            let mut elements: Vec<gst::Element> = vec![convert.clone(), yuv420_filter];

            if let Some(crop) = &opts.crop {
                add_crop(&mut elements, crop)?;
            }

            if let Some(res) = &opts.resolution {
                let videoscale = gst::ElementFactory::make("videoscale").build()?;
                forward_timestamp_meta(&videoscale);
                let capsfilter = gst::ElementFactory::make("capsfilter")
                    .name("raw_video_filter")
                    .build()?;
                let caps = gst::Caps::builder("video/x-raw")
                    .field("width", res.width as i32)
                    .field("height", res.height as i32)
                    .build();
                capsfilter.set_property("caps", &caps);
                elements.push(videoscale);
                elements.push(capsfilter);
            }

            if let Some(fps) = opts.fps {
                add_fps(&mut elements, fps)?;
            }
            if let Some(flip) = &opts.flip {
                add_flip(&mut elements, flip)?;
            }

            add_overlay(&mut elements, opts.overlay)?;

            let encoder = make_encoder(&opts.codec, opts.bitrate, &opts.encoder_profile)?;
            forward_timestamp_meta(&encoder);
            let parser = make_parser(&opts.codec)?;
            forward_timestamp_meta(&parser);
            elements.push(encoder);
            elements.push(parser);

            if sink_level == Level::Rtp {
                let payloader = make_payloader(&opts.codec)?;
                write_ntp64_to_rtp(&payloader, live);
                elements.push(payloader);
            }

            let refs: Vec<&gst::Element> = elements.iter().collect();
            bin.add_many(refs.as_slice())?;
            gst::Element::link_many(refs.as_slice())?;

            let ghost_sink = ghost_pad(&convert.static_pad("sink").unwrap())?;
            bin.add_pad(&ghost_sink)?;

            let last = elements.last().unwrap();
            let ghost_src = ghost_pad(&last.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;

            Ok(Some(bin))
        }

        (Level::Encoded, Level::Rtp) => {
            for (flag, name) in [
                (opts.overlay, "overlay"),
                (opts.resolution.is_some(), "resolution"),
                (opts.fps.is_some(), "fps"),
                (opts.flip.is_some(), "flip"),
                (opts.crop.is_some(), "crop"),
            ] {
                if flag {
                    warn!("{name} not supported for encoded → RTP (no decode step) — ignoring");
                }
            }

            let bin = gst::Bin::builder().build();

            let payloader = make_payloader(&opts.codec)?;
            write_ntp64_to_rtp(&payloader, false); // Encoded source: PTS already correct, only forward NTP-64 extension
            bin.add(&payloader)?;

            let ghost_sink = ghost_pad(&payloader.static_pad("sink").unwrap())?;
            bin.add_pad(&ghost_sink)?;

            let ghost_src = ghost_pad(&payloader.static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;

            Ok(Some(bin))
        }

        (Level::Encoded, Level::Raw) => {
            let bin = gst::Bin::builder().build();

            let decoder = make_decoder(&opts.codec)?;
            forward_timestamp_meta(&decoder);
            let convert = gst::ElementFactory::make("videoconvert").build()?;
            forward_timestamp_meta(&convert);

            let mut elements: Vec<gst::Element> = vec![decoder, convert];

            if let Some(crop) = &opts.crop {
                add_crop(&mut elements, crop)?;
            }

            if let Some(res) = &opts.resolution {
                let videoscale = gst::ElementFactory::make("videoscale").build()?;
                forward_timestamp_meta(&videoscale);
                let capsfilter = gst::ElementFactory::make("capsfilter").build()?;
                let caps = gst::Caps::builder("video/x-raw")
                    .field("width", res.width as i32)
                    .field("height", res.height as i32)
                    .build();
                capsfilter.set_property("caps", &caps);
                elements.push(videoscale);
                elements.push(capsfilter);
            }

            if let Some(fps) = opts.fps {
                add_fps(&mut elements, fps)?;
            }
            if let Some(flip) = &opts.flip {
                add_flip(&mut elements, flip)?;
            }

            add_overlay(&mut elements, opts.overlay)?;

            bin.add_many(elements.iter().collect::<Vec<_>>().as_slice())?;
            gst::Element::link_many(elements.iter().collect::<Vec<_>>().as_slice())?;

            let ghost_sink = ghost_pad(&elements.first().unwrap().static_pad("sink").unwrap())?;
            bin.add_pad(&ghost_sink)?;
            let ghost_src = ghost_pad(&elements.last().unwrap().static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;

            Ok(Some(bin))
        }

        (Level::Raw, Level::Raw) => {
            let bin = gst::Bin::builder().build();

            let convert = gst::ElementFactory::make("videoconvert").build()?;
            forward_timestamp_meta(&convert);

            let mut elements: Vec<gst::Element> = vec![convert];

            if let Some(crop) = &opts.crop {
                add_crop(&mut elements, crop)?;
            }

            if let Some(res) = &opts.resolution {
                let videoscale = gst::ElementFactory::make("videoscale").build()?;
                forward_timestamp_meta(&videoscale);
                let capsfilter = gst::ElementFactory::make("capsfilter").build()?;
                let caps = gst::Caps::builder("video/x-raw")
                    .field("width", res.width as i32)
                    .field("height", res.height as i32)
                    .build();
                capsfilter.set_property("caps", &caps);
                elements.push(videoscale);
                elements.push(capsfilter);
            }

            if let Some(fps) = opts.fps {
                add_fps(&mut elements, fps)?;
            }
            if let Some(flip) = &opts.flip {
                add_flip(&mut elements, flip)?;
            }

            add_overlay(&mut elements, opts.overlay)?;

            bin.add_many(elements.iter().collect::<Vec<_>>().as_slice())?;
            gst::Element::link_many(elements.iter().collect::<Vec<_>>().as_slice())?;

            let ghost_sink = ghost_pad(&elements.first().unwrap().static_pad("sink").unwrap())?;
            bin.add_pad(&ghost_sink)?;
            let ghost_src = ghost_pad(&elements.last().unwrap().static_pad("src").unwrap())?;
            bin.add_pad(&ghost_src)?;

            Ok(Some(bin))
        }

        _ => Err(gst::glib::bool_error!(
            "Unsupported level conversion: {:?} → {:?}",
            src_level,
            sink_level
        )),
    }
}

// ---------------------------------------------------------------------------
// Public API
// ---------------------------------------------------------------------------

/// Assemble a complete single-sink pipeline: src_bin → [convert_bin] → sink_bin.
/// A convert_bin is inserted automatically when the source and sink
/// operate at different levels (e.g. Raw camera → Rtp for WHIP).
#[allow(dead_code)]
pub fn build_pipeline(
    src: &Src,
    sink: &Sink,
    opts: &StreamOptions,
) -> Result<gst::Pipeline, crate::error::VideoError> {
    let live = src.is_live();
    let pipeline = make_pipeline(live);

    let src_bin = build_src_bin(src, &opts.codec)?;
    let sink_bin = build_sink_bin(sink, &opts.codec, live, 0)?;

    let src_level = src.output_level();
    let sink_level = sink.input_level();

    let src_elem = src_bin.upcast::<gst::Element>();
    let sink_elem = sink_bin.upcast::<gst::Element>();

    match sink_level {
        None => {
            // Sink accepts any level (e.g. Fake) — link directly
            pipeline.add_many(&[&src_elem, &sink_elem])?;
            src_elem.link(&sink_elem)?;
        }
        Some(level) if level == src_level && !opts.has_raw_processing() => {
            // Same level, no processing needed — link directly
            pipeline.add_many(&[&src_elem, &sink_elem])?;
            src_elem.link(&sink_elem)?;
        }
        Some(level) if level == src_level && src_level != Level::Raw => {
            if opts.transcode && src_level == Level::Encoded {
                // Transcode: Encoded → Raw → Encoded so processing options apply
                let decode_bin = build_convert_bin(Level::Encoded, Level::Raw, opts, live)?
                    .ok_or_else(|| gst::glib::bool_error!("Expected decode bin for transcode"))?
                    .upcast::<gst::Element>();
                let encode_bin = build_convert_bin(Level::Raw, level, opts, live)?
                    .ok_or_else(|| gst::glib::bool_error!("Expected encode bin for transcode"))?
                    .upcast::<gst::Element>();
                pipeline.add_many(&[&src_elem, &decode_bin, &encode_bin, &sink_elem])?;
                gst::Element::link_many(&[&src_elem, &decode_bin, &encode_bin, &sink_elem])?;
            } else {
                // Same encoded/RTP level with raw processing requested but no transcode — warn and pass through
                for (flag, name) in [
                    (opts.overlay, "overlay"),
                    (opts.resolution.is_some(), "resolution"),
                    (opts.fps.is_some(), "fps"),
                    (opts.flip.is_some(), "flip"),
                    (opts.crop.is_some(), "crop"),
                ] {
                    if flag {
                        warn!(
                            "{name} requested for {src_level:?} source — set transcode=true to enable"
                        );
                    }
                }
                pipeline.add_many(&[&src_elem, &sink_elem])?;
                src_elem.link(&sink_elem)?;
            }
        }
        Some(level) => {
            if opts.transcode && src_level == Level::Encoded && level != Level::Raw {
                // Transcode: Encoded → Raw (decode) → level (encode/payload)
                let decode_elem = build_convert_bin(Level::Encoded, Level::Raw, opts, live)?
                    .ok_or_else(|| gst::glib::bool_error!("Expected decode bin for transcode"))?
                    .upcast_ref::<gst::Element>()
                    .clone();
                let encode_elem = build_convert_bin(Level::Raw, level, opts, live)?
                    .ok_or_else(|| gst::glib::bool_error!("Expected encode bin for transcode"))?
                    .upcast_ref::<gst::Element>()
                    .clone();
                pipeline.add_many(&[&src_elem, &decode_elem, &encode_elem, &sink_elem])?;
                gst::Element::link_many(&[&src_elem, &decode_elem, &encode_elem, &sink_elem])?;
            } else {
                // Normal conversion
                let convert_bin =
                    build_convert_bin(src_level, level, opts, live)?.ok_or_else(|| {
                        gst::glib::bool_error!(
                            "Expected convert bin for {:?} → {:?}",
                            src_level,
                            level
                        )
                    })?;
                let convert_elem = convert_bin.upcast::<gst::Element>();
                pipeline.add_many(&[&src_elem, &convert_elem, &sink_elem])?;
                gst::Element::link_many(&[&src_elem, &convert_elem, &sink_elem])?;
            }
        }
    }

    let src_bin_elem = pipeline.by_name(SRC_BIN_NAME);

    // Log once when the first buffer flows out of the source
    if let Some(ref src_elem) = src_bin_elem {
        log_first_buffer(src_elem, src.tag(), "Streaming");
    }

    // For WHIP sinks, delay the watchdog until after ICE negotiation completes —
    // webrtcbin blocks the pipeline during ICE connecting, so no buffers flow yet.
    if !matches!(
        src,
        Src::App { .. } | Src::AppEncoded { .. } | Src::AppImage { .. } | Src::File { .. }
    ) && !matches!(sink, Sink::WHIP { .. })
    {
        let src_bin = src_bin_elem.and_then(|e| e.downcast::<gst::Bin>().ok());
        if let Some(src_bin) = src_bin {
            install_source_watchdog(&src_bin, &pipeline, std::time::Duration::from_secs(10));
        }
    }

    Ok(pipeline)
}

// ---------------------------------------------------------------------------
// Multi-sink pipeline (tee-based)
// ---------------------------------------------------------------------------

/// Link a tee's request pad to a branch element's sink pad.
pub(crate) fn link_tee_branch(
    tee: &gst::Element,
    branch: &gst::Element,
) -> Result<(), gst::glib::BoolError> {
    let tee_pad = tee
        .request_pad_simple("src_%u")
        .ok_or_else(|| gst::glib::bool_error!("Failed to request src pad from tee"))?;
    let branch_pad = branch
        .static_pad("sink")
        .ok_or_else(|| gst::glib::bool_error!("Branch has no sink pad"))?;
    tee_pad
        .link(&branch_pad)
        .map(|_| ())
        .map_err(|_| gst::glib::bool_error!("Failed to link tee to branch"))
}

/// Build a single tee branch: `queue → [convert] → sink_bin`, wrapped in a
/// bin named `branch_N`. The queue decouples the branch from the tee so a
/// slow or failing sink cannot stall other branches.
pub(crate) fn build_branch(
    sink: &Sink,
    branch_index: usize,
    from_level: Level,
    opts: &StreamOptions,
    live: bool,
) -> Result<gst::Bin, gst::glib::BoolError> {
    let branch_name = format!("branch_{}", branch_index);
    let bin = gst::Bin::builder().name(&branch_name).build();

    let queue = if live {
        gst::ElementFactory::make("queue")
            .property_from_str("leaky", "2")
            .property("max-size-buffers", 1u32)
            .build()?
    } else {
        gst::ElementFactory::make("queue")
            .property("max-size-buffers", 5u32)
            .build()?
    };

    let sink_bin = build_sink_bin(sink, &opts.codec, live, branch_index)?;
    let sink_level = sink.input_level();

    // Per-branch conversion (e.g. Encoded→Rtp payloader for WHIP after encoded tee).
    let needs_convert = match sink_level {
        None => false,
        Some(level) if level == from_level => false,
        Some(_) => true,
    };

    // Encoded branches need a parser to decouple stream-format negotiation.
    // Without this, one branch demanding byte-stream (AppEncoded) conflicts
    // with another demanding avc (qtmux/File) — the tee can't satisfy both.
    // The parser accepts any format from upstream and converts to whatever
    // downstream demands.
    let needs_parser = from_level == Level::Encoded
        && matches!(sink_level, Some(Level::Encoded) | None)
        && !needs_convert;

    let queue_sink_pad = queue.static_pad("sink").unwrap();
    let mut elements: Vec<gst::Element> = vec![queue];

    if needs_parser {
        let parser = make_parser(&opts.codec)?;
        forward_timestamp_meta(&parser);
        elements.push(parser);
    }

    if needs_convert {
        let convert_opts = StreamOptions {
            codec: opts.codec.clone(),
            ..StreamOptions::default()
        };
        let convert_bin = build_convert_bin(from_level, sink_level.unwrap(), &convert_opts, live)?
            .ok_or_else(|| {
                gst::glib::bool_error!(
                    "Cannot convert {:?} → {:?} for branch {}",
                    from_level,
                    sink_level.unwrap(),
                    branch_index
                )
            })?;
        elements.push(convert_bin.upcast::<gst::Element>());
    }

    elements.push(sink_bin.upcast::<gst::Element>());

    let refs: Vec<&gst::Element> = elements.iter().collect();
    bin.add_many(refs.as_slice())?;
    gst::Element::link_many(refs.as_slice())?;

    let ghost_sink = ghost_pad(&queue_sink_pad)?;
    bin.add_pad(&ghost_sink)?;

    Ok(bin)
}

/// Returns true if the sink requires encoded (or RTP) input.
pub(crate) fn needs_encoding(sink: &Sink) -> bool {
    matches!(sink.input_level(), Some(Level::Encoded | Level::Rtp))
}

/// Assemble a multi-sink pipeline using GStreamer `tee` elements for zero-copy
/// fan-out. Each sink gets its own branch (queue → [convert] → sink_bin)
/// wrapped in a named bin for error isolation.
///
/// `sinks` contains `(original_sink_index, sink)` pairs so branch elements
/// are named `branch_N` using the original index. WHIP sinks must be excluded
/// by the caller — they are attached separately after ICE negotiation.
///
/// Topology varies by sink requirements:
///   All encoded:  `src → [convert] → tee_enc → branches`
///   All raw:      `src → [convert] → tee_raw → branches`
///   Mixed:        `src → [convert] → tee_raw → raw branches`
///                 `                          → queue → encode → tee_enc → encoded branches`
/// Each entry in `sinks` is `(original_sink_index, sink)` where the index matches
/// the position in the full sinks list (including any WHIP sinks that were stripped
/// before this call). Branch elements are named `branch_N` using this index so names
/// stay stable regardless of which sinks were filtered out.
pub fn build_pipeline_core(
    src: &Src,
    sinks: &[(usize, &Sink)],
    opts: &StreamOptions,
) -> Result<gst::Pipeline, crate::error::VideoError> {
    let live = src.is_live();
    let pipeline = make_pipeline(live);
    let src_level = src.output_level();

    let src_bin = build_src_bin(src, &opts.codec)?;
    let src_elem = src_bin.upcast::<gst::Element>();
    pipeline.add(&src_elem)?;

    // Classify sinks.
    let needs_raw = sinks
        .iter()
        .any(|(_, s)| matches!(s.input_level(), Some(Level::Raw)));
    let needs_enc = sinks.iter().any(|(_, s)| needs_encoding(s));

    // Determine the level at which we place the first tee.
    let tee_level = if needs_raw {
        Level::Raw
    } else {
        Level::Encoded
    };

    // --- Source → first tee conversion ---
    let mut last_elem = src_elem;

    match (src_level, tee_level) {
        (a, b) if a == b && !opts.has_raw_processing() => {}
        (Level::Encoded, Level::Encoded) if opts.transcode => {
            // Transcode: decode → process → re-encode.
            let decode = build_convert_bin(Level::Encoded, Level::Raw, opts, live)?
                .ok_or_else(|| {
                    crate::error::VideoError::Config("failed to build decoder for transcode".into())
                })?
                .upcast::<gst::Element>();
            pipeline.add(&decode)?;
            last_elem.link(&decode)?;
            last_elem = decode;

            let enc_opts = StreamOptions {
                codec: opts.codec.clone(),
                bitrate: opts.bitrate,
                keyframe_interval: opts.keyframe_interval,
                ..StreamOptions::default()
            };
            let encode = build_convert_bin(Level::Raw, Level::Encoded, &enc_opts, live)?
                .ok_or_else(|| {
                    crate::error::VideoError::Config("failed to build encoder for transcode".into())
                })?
                .upcast::<gst::Element>();
            pipeline.add(&encode)?;
            last_elem.link(&encode)?;
            last_elem = encode;
        }
        _ => {
            if let Some(convert) = build_convert_bin(src_level, tee_level, opts, live)? {
                let convert_elem = convert.upcast::<gst::Element>();
                pipeline.add(&convert_elem)?;
                last_elem.link(&convert_elem)?;
                last_elem = convert_elem;
            }
        }
    }

    // --- First tee ---
    let tee_name = if needs_raw { "tee_raw" } else { "tee_enc" };
    let tee = gst::ElementFactory::make("tee").name(tee_name).build()?;
    pipeline.add(&tee)?;
    last_elem.link(&tee)?;

    // --- Build branches for sinks at the first tee level ---
    for (idx, sink) in sinks {
        // In mixed mode, encoded sinks go to the second tee (below).
        if needs_raw && needs_enc && needs_encoding(sink) {
            continue;
        }
        let branch = build_branch(sink, *idx, tee_level, opts, live)?;
        let branch_elem = branch.upcast::<gst::Element>();
        pipeline.add(&branch_elem)?;
        link_tee_branch(&tee, &branch_elem)?;
    }

    // --- Mixed: encoder chain + second tee for encoded sinks ---
    if needs_raw && needs_enc {
        let encode_queue = if live {
            gst::ElementFactory::make("queue")
                .name("encode_queue")
                .property_from_str("leaky", "2")
                .property("max-size-buffers", 1u32)
                .build()?
        } else {
            gst::ElementFactory::make("queue")
                .name("encode_queue")
                .property("max-size-buffers", 5u32)
                .build()?
        };

        let enc_opts = StreamOptions {
            codec: opts.codec.clone(),
            bitrate: opts.bitrate,
            keyframe_interval: opts.keyframe_interval,
            ..StreamOptions::default()
        };
        let encode_bin = build_convert_bin(Level::Raw, Level::Encoded, &enc_opts, live)?
            .ok_or_else(|| {
                crate::error::VideoError::Config("failed to build shared encoder".into())
            })?
            .upcast::<gst::Element>();

        let tee_enc = gst::ElementFactory::make("tee").name("tee_enc").build()?;

        pipeline.add_many(&[&encode_queue, &encode_bin, &tee_enc])?;
        link_tee_branch(&tee, &encode_queue)?;
        encode_queue.link(&encode_bin)?;
        encode_bin.link(&tee_enc)?;

        for (idx, sink) in sinks {
            if needs_encoding(sink) {
                let branch = build_branch(sink, *idx, Level::Encoded, opts, live)?;
                let branch_elem = branch.upcast::<gst::Element>();
                pipeline.add(&branch_elem)?;
                link_tee_branch(&tee_enc, &branch_elem)?;
            }
        }
    }

    // --- Source logging ---
    if let Some(src_elem) = pipeline.by_name(SRC_BIN_NAME) {
        log_first_buffer(&src_elem, src.tag(), "Streaming");
    }

    Ok(pipeline)
}

/// Cleanly remove a failed tee branch from a running pipeline.
/// Unlinks from the tee, sets to Null, and removes from the pipeline.
pub fn remove_branch(pipeline: &gst::Pipeline, branch_index: usize) {
    let branch_name = format!("branch_{}", branch_index);
    let Some(branch) = pipeline.by_name(&branch_name) else {
        return;
    };

    // Find the ghost sink pad and its upstream tee pad.
    if let Some(sink_pad) = branch.static_pad("sink")
        && let Some(tee_pad) = sink_pad.peer()
    {
        let _ = tee_pad.unlink(&sink_pad);
        if let Some(tee) = tee_pad.parent_element() {
            tee.release_request_pad(&tee_pad);
        }
    }

    let _ = branch.set_state(gst::State::Null);
    let _ = pipeline.remove(&branch);
}

/// Trait for constructing a GStreamer pipeline. `sinks` contains only non-WHIP
/// entries — nominal-video filters WHIP out before calling and adds WHIP branches
/// after this returns. Each entry is `(original_sink_index, sink)` so that branch
/// elements can be given stable names (`branch_N`) that match the full sinks list.
pub trait CreatePipeline: Send + Sync + 'static {
    fn build(
        &self,
        src: &Src,
        sinks: &[(usize, &Sink)],
        opts: &StreamOptions,
    ) -> Result<gst::Pipeline, crate::error::VideoError>;
}

/// Default pipeline builder — delegates to build_pipeline_core.
pub struct DefaultPipeline;

impl CreatePipeline for DefaultPipeline {
    fn build(
        &self,
        src: &Src,
        sinks: &[(usize, &Sink)],
        opts: &StreamOptions,
    ) -> Result<gst::Pipeline, crate::error::VideoError> {
        build_pipeline_core(src, sinks, opts)
    }
}
