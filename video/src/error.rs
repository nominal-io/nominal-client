use std::fmt;

use gstreamer as gst;

/// Unified error type for the nominal_video crate.
#[derive(Debug)]
pub enum VideoError {
    /// GStreamer initialization failure.
    GstInit(gst::glib::Error),
    /// Pipeline element creation or linking failure.
    PipelineBuild(gst::glib::BoolError),
    /// State transition failure (e.g., Playing → Null).
    StateChange(gst::StateChangeError),
    /// WHIP signaling negotiation failure.
    Whip(String),
    /// WHIP server rejected the credentials (401/403). Retrying with the same token cannot succeed.
    WhipAuth {
        status: reqwest::StatusCode,
        body: String,
    },
    /// Configuration or general error.
    Config(String),
    /// Runtime pipeline error (e.g. bus error, connection drop).
    Pipeline(String),
}

impl fmt::Display for VideoError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            VideoError::GstInit(e) => write!(f, "GStreamer init failed: {e}"),
            VideoError::PipelineBuild(e) => write!(f, "pipeline build failed: {e}"),
            VideoError::StateChange(_) => write!(
                f,
                "pipeline failed to reach Playing state (no error details available — check GStreamer debug logs)"
            ),
            VideoError::Whip(e) => write!(f, "WHIP negotiation failed: {e}"),
            VideoError::WhipAuth { status, body } => write!(
                f,
                "WHIP negotiation failed: WHIP server rejected credentials: {status} — {body}"
            ),
            VideoError::Config(e) => write!(f, "configuration error: {e}"),
            VideoError::Pipeline(e) => write!(f, "pipeline error: {e}"),
        }
    }
}

impl VideoError {
    /// Whether a reconnect attempt could clear this error.
    pub fn is_retryable(&self) -> bool {
        !matches!(self, VideoError::WhipAuth { .. })
    }
}

impl std::error::Error for VideoError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            VideoError::GstInit(e) => Some(e),
            VideoError::PipelineBuild(e) => Some(e),
            VideoError::StateChange(e) => Some(e),
            _ => None,
        }
    }
}

impl From<gst::glib::Error> for VideoError {
    fn from(e: gst::glib::Error) -> Self {
        VideoError::GstInit(e)
    }
}

impl From<gst::glib::BoolError> for VideoError {
    fn from(e: gst::glib::BoolError) -> Self {
        VideoError::PipelineBuild(e)
    }
}

impl From<gst::StateChangeError> for VideoError {
    fn from(e: gst::StateChangeError) -> Self {
        VideoError::StateChange(e)
    }
}
