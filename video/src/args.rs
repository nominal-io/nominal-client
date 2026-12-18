use std::net::SocketAddr;

use crate::whip::CredentialRefresh;

// ---------------------------------------------------------------------------
// Pipeline level — determines what conversion is needed between src and sink
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Level {
    Raw,
    Encoded,
    Rtp,
}

// ---------------------------------------------------------------------------
// Src / Sink — the two ends of a pipeline
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub enum Src {
    Test,
    Camera {
        device_index: u32,
        resolution: Option<Resolution>,
    },
    GstDevice {
        device: gstreamer::Device,
        resolution: Option<Resolution>,
    },
    RTSP {
        url: String,
    },
    UdpRtp {
        port: u16,
    },
    UdpMpegTs {
        port: u16,
    },
    Custom {
        description: String,
    },
    App {
        width: u32,
        height: u32,
        format: String,
        auto_timestamp: bool,
    },
    AppEncoded {
        codec: Codec,
    },
    AppImage {
        format: ImageFormat,
    },
    File {
        location: String,
        start_ns: Option<u64>,
    },
    Images {
        path: String,
        fps: u32,
        start_ns: Option<u64>,
    },
    Display {
        monitor_index: u32,
    },
}

impl Src {
    pub fn tag(&self) -> &'static str {
        match self {
            Src::Camera { .. } | Src::GstDevice { .. } => "Camera",
            Src::RTSP { .. } => "RTSP",
            Src::UdpRtp { .. } => "UDP",
            Src::UdpMpegTs { .. } => "UDP",
            Src::File { .. } => "File",
            Src::App { .. } => "App",
            Src::AppEncoded { .. } => "App",
            Src::AppImage { .. } => "App",
            Src::Test => "Test",
            Src::Images { .. } => "Images",
            Src::Custom { .. } => "Source",
            Src::Display { .. } => "Display",
        }
    }

    pub fn output_level(&self) -> Level {
        match self {
            Src::Test
            | Src::Camera { .. }
            | Src::GstDevice { .. }
            | Src::App { .. }
            | Src::AppImage { .. }
            | Src::Images { .. }
            | Src::File { .. }
            | Src::Display { .. } => Level::Raw,
            Src::RTSP { .. }
            | Src::UdpRtp { .. }
            | Src::UdpMpegTs { .. }
            | Src::Custom { .. }
            | Src::AppEncoded { .. } => Level::Encoded,
        }
    }

    pub fn is_live(&self) -> bool {
        !matches!(self, Src::File { .. } | Src::Images { .. })
    }

    pub fn start_ns(&self) -> Option<u64> {
        match self {
            Src::File { start_ns, .. } | Src::Images { start_ns, .. } => *start_ns,
            _ => None,
        }
    }
}

#[derive(Clone, Debug)]
pub enum Sink {
    WHIP {
        endpoint: String,
        token: Option<String>,
        stun_server: Option<String>,
        refresh: Option<CredentialRefresh>,
    },
    UdpRtp {
        host: String,
        port: u16,
    },
    UdpMpegTs {
        host: String,
        port: u16,
    },
    File {
        location: String,
    },
    Fake,
    Display,
    App {
        format: String,
    },
    AppEncoded,
}

impl Sink {
    pub fn input_level(&self) -> Option<Level> {
        match self {
            Sink::WHIP { .. } | Sink::UdpRtp { .. } => Some(Level::Rtp),
            Sink::UdpMpegTs { .. } | Sink::File { .. } | Sink::AppEncoded => Some(Level::Encoded),
            Sink::Fake => None,
            Sink::Display | Sink::App { .. } => Some(Level::Raw),
        }
    }
}

// ---------------------------------------------------------------------------
// Codec
// ---------------------------------------------------------------------------

#[cfg_attr(feature = "python", pyo3::pyclass(eq, eq_int, from_py_object))]
#[derive(Clone, Debug, PartialEq)]
pub enum Codec {
    H264,
    H265,
    AV1,
}

impl Codec {
    pub fn encoder(&self) -> &str {
        match self {
            Codec::H264 => "x264enc",
            Codec::H265 => "x265enc",
            Codec::AV1 => "rav1enc",
        }
    }

    pub fn decoder(&self) -> &str {
        match self {
            Codec::H264 => "avdec_h264",
            Codec::H265 => "avdec_h265",
            Codec::AV1 => "av1dec",
        }
    }

    pub fn parser(&self) -> &str {
        match self {
            Codec::H264 => "h264parse",
            Codec::H265 => "h265parse",
            Codec::AV1 => "av1parse",
        }
    }

    pub fn payloader(&self) -> &str {
        match self {
            Codec::H264 => "rtph264pay",
            Codec::H265 => "rtph265pay",
            Codec::AV1 => "rtpav1pay",
        }
    }

    pub fn depayloader(&self) -> &str {
        match self {
            Codec::H264 => "rtph264depay",
            Codec::H265 => "rtph265depay",
            Codec::AV1 => "rtpav1depay",
        }
    }

    pub fn encoding_name(&self) -> &str {
        match self {
            Codec::H264 => "H264",
            Codec::H265 => "H265",
            Codec::AV1 => "AV1",
        }
    }

    pub fn caps_name(&self) -> &str {
        match self {
            Codec::H264 => "video/x-h264",
            Codec::H265 => "video/x-h265",
            Codec::AV1 => "video/x-av1",
        }
    }
}

// ---------------------------------------------------------------------------
// ImageFormat
// ---------------------------------------------------------------------------

#[cfg_attr(feature = "python", pyo3::pyclass(eq, eq_int, from_py_object))]
#[derive(Clone, Debug, PartialEq)]
pub enum ImageFormat {
    Jpeg,
    Png,
}

impl ImageFormat {
    pub fn caps_name(&self) -> &str {
        match self {
            ImageFormat::Jpeg => "image/jpeg",
            ImageFormat::Png => "image/png",
        }
    }

    pub fn decoder(&self) -> &str {
        match self {
            ImageFormat::Jpeg => "jpegdec",
            ImageFormat::Png => "pngdec",
        }
    }
}

// ---------------------------------------------------------------------------
// Resolution
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Resolution {
    pub width: u32,
    pub height: u32,
}

// ---------------------------------------------------------------------------
// EncoderProfile
// ---------------------------------------------------------------------------

#[cfg_attr(feature = "python", pyo3::pyclass(eq, eq_int, from_py_object))]
#[derive(Clone, Debug, PartialEq)]
pub enum EncoderProfile {
    LowLatency,
    Balanced,
    HighQuality,
}

// ---------------------------------------------------------------------------
// FlipMode
// ---------------------------------------------------------------------------

#[cfg_attr(feature = "python", pyo3::pyclass(eq, eq_int, from_py_object))]
#[derive(Clone, Debug, PartialEq)]
pub enum FlipMode {
    Horizontal,
    Vertical,
    Rotate90,
    Rotate180,
    Rotate270,
}

// ---------------------------------------------------------------------------
// Crop — pixels to remove from each edge
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct Crop {
    pub top: u32,
    pub bottom: u32,
    pub left: u32,
    pub right: u32,
}

// ---------------------------------------------------------------------------
// ReconnectOptions — optional automatic reconnect on pipeline error
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct ReconnectOptions {
    /// How long to wait between reconnect attempts.
    pub retry_delay: std::time::Duration,
    /// Maximum number of attempts before giving up. `None` = retry forever.
    pub max_retries: Option<u32>,
    /// How long WHIP may remain disconnected before we force a rebuild.
    pub disconnect_grace: std::time::Duration,
}

impl ReconnectOptions {
    pub fn new(retry_delay: std::time::Duration) -> Self {
        Self {
            retry_delay,
            max_retries: None,
            disconnect_grace: std::time::Duration::from_secs(2),
        }
    }
}

// ---------------------------------------------------------------------------
// StreamOptions — encoding / processing parameters
// ---------------------------------------------------------------------------

#[derive(Clone, Debug)]
pub struct StreamOptions {
    pub codec: Codec,
    pub bitrate: u32,
    pub resolution: Option<Resolution>,
    pub overlay: bool,
    pub fps: Option<u32>,
    pub flip: Option<FlipMode>,
    pub crop: Option<Crop>,
    pub reconnect: Option<ReconnectOptions>,
    /// Decode and re-encode encoded sources (RTSP, AppEncoded, UdpRtp, etc.)
    /// so that `bitrate`, `resolution`, `fps`, `overlay`, `flip`, and `crop`
    /// take effect. Has no effect on raw sources.
    pub transcode: bool,
    /// Enable congestion control (AIMD) for WHIP sinks. Adjusts encoder bitrate
    /// based on packet loss and PLI signals. Has no effect on non-WHIP sinks.
    pub congestion_control: bool,
    pub keyframe_interval: u32,
    pub encoder_profile: EncoderProfile,
}

impl StreamOptions {
    /// True when any raw-video processing is requested. Used to decide whether
    /// a same-level pipeline needs a convert bin inserted.
    pub fn has_raw_processing(&self) -> bool {
        self.overlay
            || self.resolution.is_some()
            || self.fps.is_some()
            || self.flip.is_some()
            || self.crop.is_some()
    }
}

impl Default for StreamOptions {
    fn default() -> Self {
        Self {
            codec: Codec::H264,
            bitrate: 4000,
            resolution: None,
            overlay: false,
            fps: None,
            flip: None,
            crop: None,
            reconnect: None,
            transcode: false,
            congestion_control: true,
            keyframe_interval: 30,
            encoder_profile: EncoderProfile::LowLatency,
        }
    }
}

// ---------------------------------------------------------------------------
// String parsing (used by CLI / Python bindings)
// ---------------------------------------------------------------------------

pub fn parse_resolution_input(input: &str) -> Result<Resolution, String> {
    let normalized = input.trim();
    let (width_str, height_str) = normalized
        .split_once('x')
        .or_else(|| normalized.split_once('X'))
        .ok_or_else(|| {
            format!(
                "Invalid resolution '{}'. Expected format WIDTHxHEIGHT (e.g., 1280x720).",
                input
            )
        })?;

    let width = width_str
        .parse::<u32>()
        .map_err(|_| format!("Invalid width in resolution '{}'", input))?;
    let height = height_str
        .parse::<u32>()
        .map_err(|_| format!("Invalid height in resolution '{}'", input))?;

    if width == 0 || height == 0 {
        return Err(format!(
            "Invalid resolution '{}'. Width and height must be positive.",
            input
        ));
    }

    Ok(Resolution { width, height })
}

pub fn parse_src_input(source: &str) -> Result<Src, String> {
    let normalized = source.trim();
    let normalized_lower = normalized.to_ascii_lowercase();

    if normalized_lower == "test" {
        return Ok(Src::Test);
    }
    if normalized_lower == "display" {
        return Ok(Src::Display { monitor_index: 0 });
    }
    if let Some(idx) = normalized_lower.strip_prefix("display:") {
        let monitor_index = idx
            .parse::<u32>()
            .map_err(|_| format!("Invalid display monitor index: {}", idx))?;
        return Ok(Src::Display { monitor_index });
    }
    if normalized_lower == "camera" {
        return Ok(Src::Camera {
            device_index: 0,
            resolution: None,
        });
    }
    if let Some(idx) = normalized_lower.strip_prefix("camera:") {
        let device_index = idx
            .parse::<u32>()
            .map_err(|_| format!("Invalid camera device index: {}", idx))?;
        return Ok(Src::Camera {
            device_index,
            resolution: None,
        });
    }
    if normalized_lower.starts_with("rtsp://") {
        return Ok(Src::RTSP {
            url: normalized.to_string(),
        });
    }
    if normalized_lower.starts_with("udp://") {
        let port = parse_udp_port(normalized)?;
        return Ok(Src::UdpRtp { port });
    }
    if let Some(description) = normalized.strip_prefix("gst:") {
        return Ok(Src::Custom {
            description: description.trim().to_string(),
        });
    }

    Err(format!(
        "Unsupported source: {}. Use test, camera, rtsp://..., udp://..., or gst:<pipeline>",
        source
    ))
}

fn parse_udp_port(input: &str) -> Result<u16, String> {
    let location = input
        .strip_prefix("udp://")
        .ok_or_else(|| "UDP source must start with udp://".to_string())?;

    if location.is_empty() {
        return Err(
            "UDP source is missing a port: expected udp://<port> or udp://<host>:<port>"
                .to_string(),
        );
    }

    if let Ok(port) = location.parse::<u16>() {
        return Ok(port);
    }

    if let Ok(addr) = location.parse::<SocketAddr>() {
        return Ok(addr.port());
    }

    if let Some((_, port_str)) = location.rsplit_once(':') {
        return port_str
            .parse::<u16>()
            .map_err(|_| format!("Invalid UDP port in source: {}", input));
    }

    Err(format!("Invalid UDP source format: {}", input))
}
