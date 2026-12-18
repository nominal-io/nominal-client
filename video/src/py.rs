use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::Ordering;
use std::thread::JoinHandle;

use pyo3::exceptions::PyRuntimeError;
use pyo3::exceptions::PyTypeError;
use pyo3::prelude::*;
use pyo3::types::PyBytes;

use crate::args::Codec;
use crate::args::Crop;
use crate::args::EncoderProfile;
use crate::args::FlipMode;
use crate::args::ImageFormat;
use crate::args::ReconnectOptions;
use crate::args::Resolution;
use crate::args::Sink;
use crate::args::Src;
use crate::args::StreamOptions;
use crate::args::parse_resolution_input;
use crate::error::VideoError;
use crate::pipeline::h264_encoder_choice;
use crate::stream::Stream;
use crate::whip::CredentialRefresh;
use crate::whip::WhipCredentials;

#[pyclass(name = "EncodedFrame")]
pub struct PyEncodedFrame {
    #[pyo3(get)]
    pub timestamp_ns: Option<u64>,
    data: Py<PyBytes>,
}

#[pymethods]
impl PyEncodedFrame {
    #[getter]
    fn data<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        self.data.bind(py).clone()
    }
}

#[pyclass(name = "Frame")]
pub struct PyFrame {
    #[pyo3(get)]
    pub width: u32,
    #[pyo3(get)]
    pub height: u32,
    #[pyo3(get)]
    pub format: String,
    #[pyo3(get)]
    pub timestamp_ns: Option<u64>,
    data: Py<PyBytes>,
}

#[pymethods]
impl PyFrame {
    #[getter]
    fn data<'py>(&self, py: Python<'py>) -> Bound<'py, PyBytes> {
        self.data.bind(py).clone()
    }
}

fn py_err(message: impl Into<String>) -> PyErr {
    PyRuntimeError::new_err(message.into())
}

#[pyclass(name = "Src")]
#[derive(Clone)]
struct PySrc(Src);

#[pymethods]
impl PySrc {
    #[staticmethod]
    fn test() -> Self {
        PySrc(Src::Test)
    }

    #[staticmethod]
    #[pyo3(signature = (device_index=0, resolution=None))]
    fn camera(device_index: u32, resolution: Option<&str>) -> PyResult<Self> {
        let resolution = match resolution {
            Some(r) => Some(parse_resolution_input(r).map_err(py_err)?),
            None => None,
        };
        Ok(PySrc(Src::Camera {
            device_index,
            resolution,
        }))
    }

    #[staticmethod]
    fn rtsp(url: String) -> Self {
        PySrc(Src::RTSP { url })
    }

    #[staticmethod]
    fn udp_rtp(port: u16) -> Self {
        PySrc(Src::UdpRtp { port })
    }

    #[staticmethod]
    fn udp_mpegts(port: u16) -> Self {
        PySrc(Src::UdpMpegTs { port })
    }

    #[staticmethod]
    fn custom(description: String) -> Self {
        PySrc(Src::Custom { description })
    }

    #[staticmethod]
    #[pyo3(signature = (location, start_ns=None))]
    fn file(location: String, start_ns: Option<u64>) -> Self {
        PySrc(Src::File { location, start_ns })
    }

    #[staticmethod]
    #[pyo3(signature = (path, fps, start_ns=None))]
    fn images(path: String, fps: u32, start_ns: Option<u64>) -> Self {
        PySrc(Src::Images {
            path,
            fps,
            start_ns,
        })
    }

    #[staticmethod]
    #[pyo3(signature = (width, height, format="RGB", auto_timestamp=true))]
    fn app(width: u32, height: u32, format: &str, auto_timestamp: bool) -> Self {
        PySrc(Src::App {
            width,
            height,
            format: format.to_string(),
            auto_timestamp,
        })
    }

    #[staticmethod]
    #[pyo3(signature = (codec=None))]
    fn app_encoded(codec: Option<Codec>) -> Self {
        PySrc(Src::AppEncoded {
            codec: codec.unwrap_or(Codec::H264),
        })
    }

    #[staticmethod]
    fn app_image(format: ImageFormat) -> Self {
        PySrc(Src::AppImage { format })
    }

    #[staticmethod]
    #[pyo3(signature = (monitor_index=0))]
    fn display(monitor_index: u32) -> Self {
        PySrc(Src::Display { monitor_index })
    }
}

fn build_stream_options(opts: PyStreamOptions) -> PyResult<StreamOptions> {
    let resolution = build_resolution(opts.resolution.as_deref())?;
    let crop = opts.crop.map(|c| Crop {
        top: c.top,
        bottom: c.bottom,
        left: c.left,
        right: c.right,
    });
    Ok(StreamOptions {
        codec: opts.codec,
        bitrate: opts.bitrate,
        resolution,
        overlay: opts.overlay,
        fps: opts.fps,
        flip: opts.flip,
        crop,
        keyframe_interval: opts.keyframe_interval,
        reconnect: opts.reconnect.map(|r| r.into()),
        transcode: opts.transcode,
        congestion_control: opts.congestion_control,
        encoder_profile: opts.encoder_profile,
    })
}

fn build_resolution(resolution: Option<&str>) -> PyResult<Option<Resolution>> {
    match resolution {
        Some(value) => parse_resolution_input(value).map(Some).map_err(py_err),
        None => Ok(None),
    }
}

/// Wrap a Python `() -> (endpoint, token)` callable as a [`CredentialRefresh`].
fn credential_refresh(hook: Bound<'_, PyAny>) -> PyResult<CredentialRefresh> {
    if !hook.is_callable() {
        return Err(PyTypeError::new_err("refresh_credentials must be callable"));
    }
    let hook = hook.unbind();
    Ok(CredentialRefresh::new(move || {
        Python::with_gil(|py| {
            hook.call0(py)
                .and_then(|creds| creds.extract::<(String, Option<String>)>(py))
                .map(|(endpoint, token)| WhipCredentials { endpoint, token })
                .map_err(|e| e.to_string())
        })
    }))
}

#[pyclass(name = "Sink")]
#[derive(Clone)]
struct PySink(Sink);

#[pymethods]
impl PySink {
    /// `refresh_credentials` is called with no arguments and returns `(endpoint, token)`.
    /// It runs on a background thread, at most once per negotiation, only after the WHIP
    /// server rejects the current credentials with 401/403. It must not call methods on
    /// its own `Stream` (`close()` would wait for the thread waiting on the hook), and it
    /// should time out its own network calls.
    #[staticmethod]
    #[pyo3(signature = (endpoint, token=None, stun_server=None, refresh_credentials=None))]
    fn whip(
        endpoint: String,
        token: Option<String>,
        stun_server: Option<String>,
        refresh_credentials: Option<Bound<'_, PyAny>>,
    ) -> PyResult<Self> {
        Ok(PySink(Sink::WHIP {
            endpoint,
            token,
            stun_server,
            refresh: refresh_credentials.map(credential_refresh).transpose()?,
        }))
    }

    #[staticmethod]
    fn udp_rtp(host: String, port: u16) -> Self {
        PySink(Sink::UdpRtp { host, port })
    }

    #[staticmethod]
    fn udp_mpegts(host: String, port: u16) -> Self {
        PySink(Sink::UdpMpegTs { host, port })
    }

    #[staticmethod]
    fn app_encoded() -> Self {
        PySink(Sink::AppEncoded)
    }

    #[staticmethod]
    fn fake() -> Self {
        PySink(Sink::Fake)
    }

    #[staticmethod]
    fn file(location: String) -> Self {
        PySink(Sink::File { location })
    }

    #[staticmethod]
    fn display() -> Self {
        PySink(Sink::Display)
    }

    #[staticmethod]
    #[pyo3(signature = (format="RGB"))]
    fn app(format: &str) -> Self {
        PySink(Sink::App {
            format: format.to_string(),
        })
    }
}

#[pyclass(name = "Crop")]
#[derive(Clone)]
struct PyCrop {
    #[pyo3(get, set)]
    top: u32,
    #[pyo3(get, set)]
    bottom: u32,
    #[pyo3(get, set)]
    left: u32,
    #[pyo3(get, set)]
    right: u32,
}

#[pymethods]
impl PyCrop {
    #[new]
    #[pyo3(signature = (top=0, bottom=0, left=0, right=0))]
    fn new(top: u32, bottom: u32, left: u32, right: u32) -> Self {
        Self {
            top,
            bottom,
            left,
            right,
        }
    }
}

#[pyclass(name = "StreamOptions")]
#[derive(Clone)]
struct PyStreamOptions {
    #[pyo3(get, set)]
    codec: Codec,
    #[pyo3(get, set)]
    bitrate: u32,
    #[pyo3(get, set)]
    resolution: Option<String>,
    #[pyo3(get, set)]
    overlay: bool,
    #[pyo3(get, set)]
    fps: Option<u32>,
    #[pyo3(get, set)]
    flip: Option<FlipMode>,
    #[pyo3(get, set)]
    crop: Option<PyCrop>,
    #[pyo3(get, set)]
    reconnect: Option<PyReconnectOptions>,
    #[pyo3(get, set)]
    transcode: bool,
    #[pyo3(get, set)]
    congestion_control: bool,
    #[pyo3(get, set)]
    keyframe_interval: u32,
    #[pyo3(get, set)]
    encoder_profile: EncoderProfile,
}

#[pymethods]
impl PyStreamOptions {
    #[new]
    #[pyo3(signature = (codec=None, bitrate=4000, resolution=None, overlay=false, fps=None, keyframe_interval=30, flip=None, crop=None, reconnect=None, transcode=false, congestion_control=true, encoder_profile=None))]
    fn new(
        codec: Option<Codec>,
        bitrate: u32,
        resolution: Option<String>,
        overlay: bool,
        fps: Option<u32>,
        keyframe_interval: u32,
        flip: Option<FlipMode>,
        crop: Option<PyCrop>,
        reconnect: Option<PyReconnectOptions>,
        transcode: bool,
        congestion_control: bool,
        encoder_profile: Option<EncoderProfile>,
    ) -> Self {
        Self {
            codec: codec.unwrap_or(Codec::H264),
            bitrate,
            resolution,
            overlay,
            fps,
            flip,
            crop,
            reconnect,
            keyframe_interval,
            transcode,
            congestion_control,
            encoder_profile: encoder_profile.unwrap_or(EncoderProfile::LowLatency),
        }
    }
}

impl Default for PyStreamOptions {
    fn default() -> Self {
        Self {
            codec: Codec::H264,
            bitrate: 4000,
            resolution: None,
            overlay: false,
            transcode: false,
            congestion_control: true,
            fps: None,
            flip: None,
            crop: None,
            reconnect: None,
            keyframe_interval: 30,
            encoder_profile: EncoderProfile::LowLatency,
        }
    }
}

#[pyclass(name = "ReconnectOptions")]
#[derive(Clone)]
struct PyReconnectOptions {
    #[pyo3(get, set)]
    retry_delay_s: f64,
    #[pyo3(get, set)]
    max_retries: Option<u32>,
    #[pyo3(get, set)]
    disconnect_grace_s: f64,
}

#[pymethods]
impl PyReconnectOptions {
    #[new]
    #[pyo3(signature = (retry_delay_s=2.0, max_retries=None, disconnect_grace_s=2.0))]
    fn new(retry_delay_s: f64, max_retries: Option<u32>, disconnect_grace_s: f64) -> Self {
        Self {
            retry_delay_s,
            max_retries,
            disconnect_grace_s,
        }
    }
}

impl From<PyReconnectOptions> for ReconnectOptions {
    fn from(c: PyReconnectOptions) -> Self {
        ReconnectOptions {
            retry_delay: std::time::Duration::from_secs_f64(c.retry_delay_s),
            max_retries: c.max_retries,
            disconnect_grace: std::time::Duration::from_secs_f64(c.disconnect_grace_s),
        }
    }
}

// ---------------------------------------------------------------------------
// Stream — Python-facing handle
// ---------------------------------------------------------------------------

enum PySinkSpec {
    Single(PySink),
    Multi(Vec<PySink>),
}

#[pyclass(name = "Stream")]
struct PyStream {
    src: PySrc,
    sinks: PySinkSpec,
    opts: PyStreamOptions,
    inner: Mutex<Option<Arc<Stream<crate::pipeline::DefaultPipeline>>>>,
    thread: Mutex<Option<JoinHandle<Result<(), VideoError>>>>,
}

impl PyStream {
    fn get_inner(&self) -> PyResult<Arc<Stream>> {
        self.inner
            .lock()
            .unwrap()
            .as_ref()
            .map(Arc::clone)
            .ok_or_else(|| {
                py_err("stream not open — call open() first or use as a context manager")
            })
    }

    fn join_thread(&self, py: Python<'_>) -> PyResult<()> {
        let handle = self.thread.lock().unwrap().take();
        if let Some(h) = handle {
            py.allow_threads(|| h.join())
                .map_err(|_| py_err("stream thread panicked"))?
                .map_err(|e| py_err(e.to_string()))?;
        }
        Ok(())
    }
}

#[pymethods]
impl PyStream {
    /// Configure a stream. Does not start the pipeline — call open() or use as a context manager.
    #[new]
    #[pyo3(signature = (src, sink, options=None))]
    fn new(
        src: PySrc,
        sink: pyo3::Bound<'_, pyo3::PyAny>,
        options: Option<PyStreamOptions>,
    ) -> PyResult<Self> {
        let sinks = if let Ok(list) = sink.downcast::<pyo3::types::PyList>() {
            let mut sinks: Vec<PySink> = list
                .iter()
                .map(|item| item.extract::<PySink>())
                .collect::<PyResult<_>>()?;
            if sinks.len() == 1 {
                PySinkSpec::Single(sinks.remove(0))
            } else {
                PySinkSpec::Multi(sinks)
            }
        } else {
            PySinkSpec::Single(sink.extract::<PySink>()?)
        };
        Ok(Self {
            src,
            sinks,
            opts: options.unwrap_or_default(),
            inner: Mutex::new(None),
            thread: Mutex::new(None),
        })
    }

    /// Build and start the pipeline. Idempotent — safe to call multiple times.
    fn open(&self, py: Python<'_>) -> PyResult<()> {
        if self.inner.lock().unwrap().is_some() {
            return Ok(());
        }
        let opts = build_stream_options(self.opts.clone())?;
        let stream = match &self.sinks {
            PySinkSpec::Single(sink) => py
                .allow_threads(|| {
                    Stream::start(&self.src.0, &sink.0, opts, crate::pipeline::DefaultPipeline)
                })
                .map_err(|e| py_err(e.to_string()))?,
            PySinkSpec::Multi(sinks) => {
                let sink_vec: Vec<Sink> = sinks.iter().map(|s| s.0.clone()).collect();
                py.allow_threads(|| {
                    Stream::start_multi(
                        &self.src.0,
                        &sink_vec,
                        opts,
                        crate::pipeline::DefaultPipeline,
                    )
                })
                .map_err(|e| py_err(e.to_string()))?
            }
        };
        let inner = Arc::new(stream);
        let bg = Arc::clone(&inner);
        let thread = std::thread::spawn(move || bg.run(None));
        let mut lock = self.inner.lock().unwrap();
        if lock.is_some() {
            return Ok(());
        } // race guard
        *lock = Some(inner);
        *self.thread.lock().unwrap() = Some(thread);
        Ok(())
    }

    /// Block until the stream ends or errors. Handles Ctrl+C cleanly.
    #[pyo3(signature = (seconds=None))]
    fn run(&self, py: Python<'_>, seconds: Option<f64>) -> PyResult<()> {
        let inner = self.get_inner()?;
        let deadline =
            seconds.map(|s| std::time::Instant::now() + std::time::Duration::from_secs_f64(s));
        let mut interrupted = false;

        loop {
            if let Some(d) = deadline
                && std::time::Instant::now() >= d
            {
                inner.stopped.store(true, Ordering::Relaxed);
                break;
            }

            let done = self
                .thread
                .lock()
                .unwrap()
                .as_ref()
                .map(|h| h.is_finished())
                .unwrap_or(true);
            if done {
                break;
            }

            if !interrupted && py.check_signals().is_err() {
                inner.stopped.store(true, Ordering::Relaxed);
                interrupted = true;
            }

            py.allow_threads(|| std::thread::sleep(std::time::Duration::from_millis(100)));
        }

        let result = self.close(py);
        if interrupted {
            return Err(pyo3::exceptions::PyKeyboardInterrupt::new_err(
                "interrupted",
            ));
        }
        result
    }

    /// Gracefully stop: signal the bus thread, wait for it, tear down the pipeline.
    /// Idempotent — safe to call multiple times. Stream can be reopened with open() after close().
    fn close(&self, py: Python<'_>) -> PyResult<()> {
        let inner = self.inner.lock().unwrap().take();
        if let Some(i) = inner {
            i.stopped.store(true, Ordering::Relaxed);
            let run_result = self.join_thread(py);
            let stop_result = py
                .allow_threads(|| i.stop())
                .map_err(|e| py_err(e.to_string()));
            run_result.and(stop_result)?;
        }
        Ok(())
    }

    /// Stop and restart the pipeline.
    fn restart(&self, py: Python<'_>) -> PyResult<()> {
        self.close(py)?;
        self.open(py)
    }

    fn __enter__<'a>(slf: PyRef<'a, Self>, py: Python<'a>) -> PyResult<PyRef<'a, Self>> {
        slf.open(py)?;
        Ok(slf)
    }

    fn __exit__(
        &self,
        py: Python<'_>,
        _exc_type: PyObject,
        _exc_val: PyObject,
        _exc_tb: PyObject,
    ) -> PyResult<bool> {
        self.close(py)?;
        Ok(false)
    }

    #[pyo3(signature = (timeout_ms=None))]
    fn recv_encoded(
        &self,
        py: Python<'_>,
        timeout_ms: Option<u64>,
    ) -> PyResult<Option<PyEncodedFrame>> {
        let has_app_encoded = match &self.sinks {
            PySinkSpec::Single(s) => matches!(s.0, Sink::AppEncoded),
            PySinkSpec::Multi(ss) => ss.iter().any(|s| matches!(s.0, Sink::AppEncoded)),
        };
        if !has_app_encoded {
            return Err(py_err("recv_encoded requires Sink.app_encoded()"));
        }

        let inner = self.get_inner()?;

        if self
            .thread
            .lock()
            .unwrap()
            .as_ref()
            .map(|h| h.is_finished())
            .unwrap_or(false)
        {
            self.join_thread(py)?;
            return Ok(None);
        }

        match py.allow_threads(|| inner.recv_encoded(timeout_ms)) {
            Some(frame) => Ok(Some(PyEncodedFrame {
                timestamp_ns: frame.timestamp_ns(),
                data: PyBytes::new(py, frame.data()).into(),
            })),
            None => Ok(None),
        }
    }

    #[pyo3(signature = (data, timestamp_ns=None))]
    fn send_frame(&self, py: Python<'_>, data: &[u8], timestamp_ns: Option<u64>) -> bool {
        let Ok(inner) = self.get_inner() else {
            return false;
        };
        let data = data.to_vec();
        // A failed pipeline is rebuilt inside, and the refresh hook needs the GIL.
        py.allow_threads(|| inner.send_frame(data, timestamp_ns))
    }

    #[pyo3(signature = (data, timestamp_ns=None))]
    fn send_encoded(&self, py: Python<'_>, data: &[u8], timestamp_ns: Option<u64>) -> bool {
        let Ok(inner) = self.get_inner() else {
            return false;
        };
        let data = data.to_vec();
        py.allow_threads(|| inner.send_encoded(data, timestamp_ns))
    }

    #[pyo3(signature = (timeout_ms=None))]
    fn recv_frame(&self, py: Python<'_>, timeout_ms: Option<u64>) -> PyResult<Option<PyFrame>> {
        let inner = self.get_inner()?;

        if self
            .thread
            .lock()
            .unwrap()
            .as_ref()
            .map(|h| h.is_finished())
            .unwrap_or(false)
        {
            self.join_thread(py)?;
            return Ok(None);
        }

        match py.allow_threads(|| inner.recv_frame(timeout_ms)) {
            Some(frame) => Ok(Some(PyFrame {
                width: frame.width(),
                height: frame.height(),
                format: frame.format().to_string(),
                timestamp_ns: frame.timestamp_ns(),
                data: PyBytes::new(py, frame.data()).into(),
            })),
            None => Ok(None),
        }
    }
}

impl Drop for PyStream {
    fn drop(&mut self) {
        if let Some(i) = self.inner.lock().unwrap().as_ref() {
            i.stopped.store(true, Ordering::Relaxed);
        }
    }
}

#[pyfunction]
fn h264_encoder() -> &'static str {
    h264_encoder_choice()
}

#[pymodule]
fn _video(_py: Python<'_>, m: &Bound<'_, PyModule>) -> PyResult<()> {
    pyo3_log::init();
    m.add_class::<PyEncodedFrame>()?;
    m.add_class::<PyFrame>()?;
    m.add_class::<PyCrop>()?;
    m.add_class::<PyStreamOptions>()?;
    m.add_class::<PyReconnectOptions>()?;
    m.add_class::<PyStream>()?;
    m.add_class::<Codec>()?;
    m.add_class::<EncoderProfile>()?;
    m.add_class::<ImageFormat>()?;
    m.add_class::<FlipMode>()?;
    m.add_class::<PySrc>()?;
    m.add_class::<PySink>()?;
    m.add_function(wrap_pyfunction!(h264_encoder, m)?)?;
    Ok(())
}
