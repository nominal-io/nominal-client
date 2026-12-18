use gstreamer as gst;
use gstreamer::prelude::*;

/// Outcome of processing a single bus message.
pub enum BusOutcome {
    /// Pipeline reached Playing state.
    Playing,
    /// Normal completion (EOS).
    Done,
    /// Pipeline error with a human-readable message.
    /// The optional branch index identifies which tee branch failed (multi-sink only).
    Error(String, Option<usize>),
    /// Non-fatal warning (e.g. ICE failure, DTLS issue, connection drop).
    Warning(String),
    /// UDP source received no data within its idle timeout.
    IdleTimeout,
}

/// Walk up the element hierarchy to find a branch bin (named "branch_N").
/// Returns the branch index if the error originated inside a tee branch.
fn identify_branch(msg: &gst::Message) -> Option<usize> {
    let src = msg.src()?;
    let mut current: gst::Object = src.clone().upcast();
    loop {
        let name = current.name();
        if let Some(idx_str) = name.strip_prefix("branch_") {
            return idx_str.parse().ok();
        }
        current = current.parent()?;
    }
}

/// Process a single bus message and return an outcome if it's significant.
/// Returns None for messages that don't require action.
pub fn handle_message(msg: &gst::Message, pipeline: &gst::Pipeline) -> Option<BusOutcome> {
    match msg.view() {
        gst::MessageView::Error(err) => {
            let branch = identify_branch(msg);
            Some(BusOutcome::Error(format_gst_error(err, msg), branch))
        }
        gst::MessageView::Warning(warn) => Some(BusOutcome::Warning(format_gst_warning(warn, msg))),
        gst::MessageView::Eos(_) => Some(BusOutcome::Done),
        gst::MessageView::StateChanged(sc)
            if is_pipeline_msg(msg, pipeline) && sc.current() == gst::State::Playing =>
        {
            Some(BusOutcome::Playing)
        }
        gst::MessageView::AsyncDone(_) if pipeline.current_state() == gst::State::Playing => {
            Some(BusOutcome::Playing)
        }
        gst::MessageView::Element(_) => {
            let is_udp_timeout = msg
                .structure()
                .map(|s| s.name() == "GstUDPSrcTimeout")
                .unwrap_or(false);
            if is_udp_timeout {
                Some(BusOutcome::IdleTimeout)
            } else {
                None
            }
        }
        _ => None,
    }
}

fn element_name(msg: &gst::Message) -> String {
    msg.src()
        .map(|s| s.name().to_string())
        .unwrap_or_else(|| "unknown".into())
}

pub fn format_gst_error(err: &gst::message::Error, msg: &gst::Message) -> String {
    format!(
        "[{}] {}\n  debug: {}",
        element_name(msg),
        err.error(),
        err.debug().as_deref().unwrap_or("none"),
    )
}

pub fn format_gst_warning(warn: &gst::message::Warning, msg: &gst::Message) -> String {
    format!(
        "[{}] {}\n  debug: {}",
        element_name(msg),
        warn.error(),
        warn.debug().as_deref().unwrap_or("none"),
    )
}

fn is_pipeline_msg(msg: &gst::Message, pipeline: &gst::Pipeline) -> bool {
    msg.src()
        .as_ref()
        .map(|s| *s == pipeline.upcast_ref::<gst::Object>())
        .unwrap_or(false)
}
