mod batching;

use std::collections::HashMap;
use std::fmt::Debug;
use std::path::PathBuf;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::AtomicUsize;
use std::sync::atomic::Ordering;
use std::sync::Arc;
use std::thread;
use std::time::Duration;
use std::time::Instant;
use std::time::UNIX_EPOCH;

use batching::for_each_record;
use batching::points_len;
use conjure_object::BearerToken;
use conjure_object::ResourceIdentifier;
use nominal_api::tonic::io::nominal::scout::api::proto::array_points::ArrayType;
use nominal_api::tonic::io::nominal::scout::api::proto::points::PointsType;
use nominal_api::tonic::io::nominal::scout::api::proto::ArrayPoints;
use nominal_api::tonic::io::nominal::scout::api::proto::Channel;
use nominal_api::tonic::io::nominal::scout::api::proto::DoubleArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
use nominal_api::tonic::io::nominal::scout::api::proto::IntegerPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::Points;
use nominal_api::tonic::io::nominal::scout::api::proto::Series;
use nominal_api::tonic::io::nominal::scout::api::proto::StringArrayPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StringPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::StructPoint;
use nominal_api::tonic::io::nominal::scout::api::proto::Uint64Point;
use nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal;
use parking_lot::Condvar;
use parking_lot::Mutex;
use parking_lot::MutexGuard;
use tracing::debug;
use tracing::error;
use tracing::info;

use crate::client::NominalApiClients;
use crate::client::ProductAgent;
use crate::client::PRODUCTION_API_URL;
use crate::close::CloseAction;
use crate::close::CloseHandler;
use crate::close::StreamFile;
use crate::close::StreamFileKind;
use crate::close::UploadOnClose;
use crate::close::UploadOnCloseOpts;
use crate::consumer::describe_request_error;
use crate::consumer::AvroFileConsumer;
use crate::consumer::DualWriteRequestConsumer;
use crate::consumer::ListeningWriteRequestConsumer;
use crate::consumer::NominalCoreConsumer;
use crate::consumer::RequestConsumerWithFallback;
use crate::consumer::WriteRequestConsumer;
use crate::listener::LoggingListener;
use crate::types::ChannelDescriptor;
use crate::types::IntoPoints;
use crate::types::IntoTimestamp;

/// Configuration for a [`NominalDatasetStream`].
///
/// Marked `#[non_exhaustive]` so new options can be added without a breaking change.
/// Construct with [`NominalStreamOpts::default`] and customise via the `with_*` methods.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct NominalStreamOpts {
    /// Maximum submitted data points per output request. Must be greater than zero.
    /// Oversized buffers are split by the background processor.
    pub max_points_per_record: usize,
    pub max_request_delay: Duration,
    pub max_buffered_requests: usize,
    /// Number of threads sending requests to the consumer. Must be greater than zero.
    pub request_dispatcher_tasks: usize,
    pub base_api_url: String,
    /// Emit request runtime metrics from the builder's Core consumer. Disabled by default.
    ///
    /// Completed request metrics piggyback on later data requests to the same dataset.
    /// Pending metrics are bounded and discarded on shutdown; no extra requests are sent.
    /// File-only streams are unaffected.
    /// Configure manually supplied consumers separately.
    pub track_metrics: bool,
    /// Channels the caller emits through the stream that carry metrics rather than data,
    /// beyond the request metrics `track_metrics` emits itself. They are excluded from
    /// request latency measurements when `track_metrics` is enabled.
    pub additional_metric_channels: Vec<String>,
    /// Program name and version at the start of the `User-Agent` header of requests from the
    /// Core consumer [`NominalDatasetStreamBuilder`] builds. See [`ProductAgent`].
    ///
    /// Consumers passed to [`NominalDatasetStream::new_with_consumer`] keep the agent of the
    /// clients they were built with. Build those clients with
    /// [`NominalApiClients::try_from_url`].
    pub user_agent: ProductAgent,
}

impl Default for NominalStreamOpts {
    fn default() -> Self {
        Self {
            max_points_per_record: 250_000,
            max_request_delay: Duration::from_millis(100),
            max_buffered_requests: 4,
            request_dispatcher_tasks: 8,
            base_api_url: PRODUCTION_API_URL.to_string(),
            track_metrics: false,
            additional_metric_channels: Vec::new(),
            user_agent: ProductAgent::default(),
        }
    }
}

impl NominalStreamOpts {
    pub fn with_max_points_per_record(mut self, max_points_per_record: usize) -> Self {
        self.max_points_per_record = max_points_per_record;
        self
    }

    pub fn with_max_request_delay(mut self, max_request_delay: Duration) -> Self {
        self.max_request_delay = max_request_delay;
        self
    }

    pub fn with_max_buffered_requests(mut self, max_buffered_requests: usize) -> Self {
        self.max_buffered_requests = max_buffered_requests;
        self
    }

    pub fn with_request_dispatcher_tasks(mut self, request_dispatcher_tasks: usize) -> Self {
        self.request_dispatcher_tasks = request_dispatcher_tasks;
        self
    }

    pub fn with_base_api_url(mut self, base_api_url: impl Into<String>) -> Self {
        self.base_api_url = base_api_url.into();
        self
    }

    pub fn with_track_metrics(mut self, track_metrics: bool) -> Self {
        self.track_metrics = track_metrics;
        self
    }

    pub fn with_additional_metric_channels(
        mut self,
        channels: impl IntoIterator<Item = impl Into<String>>,
    ) -> Self {
        self.additional_metric_channels = channels.into_iter().map(Into::into).collect();
        self
    }

    pub fn with_user_agent(mut self, user_agent: ProductAgent) -> Self {
        self.user_agent = user_agent;
        self
    }
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum StreamBuildError {
    #[error("invalid stream configuration: {0}")]
    Invalid(&'static str),
    #[error("failed to open {}: {source}", path.display())]
    File {
        path: PathBuf,
        #[source]
        source: std::io::Error,
    },
    #[error("invalid base API url {url:?}: {source}")]
    InvalidUrl {
        url: String,
        #[source]
        source: url::ParseError,
    },
    #[error("failed to create Nominal API clients: {0}")]
    Client(String),
}

impl StreamBuildError {
    fn file(path: &std::path::Path, source: std::io::Error) -> Self {
        Self::File {
            path: path.to_path_buf(),
            source,
        }
    }
}

/// Appends the current UTC time to the file name, before any extension.
fn with_start_time(path: &std::path::Path) -> PathBuf {
    let datetime = chrono::Utc::now().format("%Y%m%d_%H%M%S");
    let mut name = path.file_stem().unwrap_or_default().to_os_string();
    name.push(format!("_{datetime}"));
    if let Some(extension) = path.extension() {
        name.push(".");
        name.push(extension);
    }
    path.with_file_name(name)
}

#[derive(Debug, Clone)]
enum OnClose {
    Handler(Arc<dyn CloseHandler>),
    Upload(UploadOnCloseOpts),
}

#[derive(Default)]
pub struct NominalDatasetStreamBuilder {
    stream_to_core: Option<(BearerToken, ResourceIdentifier, tokio::runtime::Handle)>,
    stream_to_file: Option<PathBuf>,
    file_fallback: Option<PathBuf>,
    listeners: Vec<Arc<dyn crate::listener::NominalStreamListener>>,
    on_close: Option<OnClose>,
    opts: NominalStreamOpts,
}

impl Debug for NominalDatasetStreamBuilder {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NominalDatasetStreamBuilder")
            .field("stream_to_core", &self.stream_to_core.is_some())
            .field("stream_to_file", &self.stream_to_file)
            .field("file_fallback", &self.file_fallback)
            .field("listeners", &self.listeners.len())
            .field("on_close", &self.on_close)
            .finish()
    }
}

impl NominalDatasetStreamBuilder {
    pub fn new() -> Self {
        Self::default()
    }
}

impl NominalDatasetStreamBuilder {
    pub fn stream_to_core(
        self,
        bearer_token: BearerToken,
        dataset: ResourceIdentifier,
        handle: tokio::runtime::Handle,
    ) -> NominalDatasetStreamBuilder {
        NominalDatasetStreamBuilder {
            stream_to_core: Some((bearer_token, dataset, handle)),
            stream_to_file: self.stream_to_file,
            file_fallback: self.file_fallback,
            listeners: self.listeners,
            on_close: self.on_close,
            opts: self.opts,
        }
    }

    pub fn stream_to_file(mut self, file_path: impl Into<PathBuf>) -> Self {
        self.stream_to_file = Some(file_path.into());
        self
    }

    pub fn with_file_fallback(mut self, file_path: impl Into<PathBuf>) -> Self {
        self.file_fallback = Some(file_path.into());
        self
    }

    pub fn add_listener(
        mut self,
        listener: Arc<dyn crate::listener::NominalStreamListener>,
    ) -> Self {
        self.listeners.push(listener);
        self
    }

    pub fn with_listeners(
        mut self,
        listeners: Vec<Arc<dyn crate::listener::NominalStreamListener>>,
    ) -> Self {
        self.listeners = listeners;
        self
    }

    pub fn with_options(mut self, opts: NominalStreamOpts) -> Self {
        self.opts = opts;
        self
    }

    /// Runs `handler` when the stream is dropped, with the files the stream wrote instead of
    /// delivering live. See [`CloseHandler`]. Replaces [`Self::upload_on_close`].
    pub fn on_close(mut self, handler: impl CloseHandler + 'static) -> Self {
        self.on_close = Some(OnClose::Handler(Arc::new(handler)));
        self
    }

    /// When the stream is dropped, uploads the [`with_file_fallback`](Self::with_file_fallback)
    /// file and ingests it into the stream's dataset, so requests that failed or timed out
    /// still reach Nominal. Requires [`stream_to_core`](Self::stream_to_core) and
    /// [`with_file_fallback`](Self::with_file_fallback). See [`UploadOnClose`]. Replaces
    /// [`Self::on_close`].
    pub fn upload_on_close(mut self, opts: UploadOnCloseOpts) -> Self {
        self.on_close = Some(OnClose::Upload(opts));
        self
    }

    #[cfg(feature = "logging")]
    fn init_logging(self, directive: Option<&str>) -> Self {
        crate::logging::init(directive);

        self
    }

    #[cfg(feature = "logging")]
    pub fn enable_logging(self) -> Self {
        self.init_logging(None)
    }

    #[cfg(feature = "logging")]
    pub fn enable_logging_with_directive(self, log_directive: &str) -> Self {
        self.init_logging(Some(log_directive))
    }

    /// Validates the configuration and starts the stream.
    ///
    /// # Panics
    /// Panics where [`Self::try_build`] returns an error.
    pub fn build(self) -> NominalDatasetStream {
        self.try_build().unwrap_or_else(|e| panic!("{e}"))
    }

    /// Validates the configuration and starts the stream.
    ///
    /// The `stream_to_file` file is created here, replacing any existing file. The
    /// `with_file_fallback` file is created when a request first fails, and is
    /// named after the given path with the stream's start time (UTC) appended to
    /// the file name: `fallback.avro` becomes `fallback_20260101_120000.avro`.
    pub fn try_build(self) -> Result<NominalDatasetStream, StreamBuildError> {
        if self.stream_to_core.is_none() && self.stream_to_file.is_none() {
            return Err(StreamBuildError::Invalid(
                "nominal dataset stream must either stream to file or core",
            ));
        }
        if self.stream_to_core.is_some()
            && self.stream_to_file.is_some()
            && self.file_fallback.is_some()
        {
            return Err(StreamBuildError::Invalid(
                "must choose one of stream_to_file and file_fallback when streaming to core",
            ));
        }

        if matches!(self.on_close, Some(OnClose::Upload(_))) {
            if self.stream_to_core.is_none() {
                return Err(StreamBuildError::Invalid(
                    "upload_on_close requires stream_to_core",
                ));
            }
            if self.file_fallback.is_none() {
                return Err(StreamBuildError::Invalid(
                    "upload_on_close requires with_file_fallback",
                ));
            }
        }

        if self.opts.max_points_per_record == 0 {
            return Err(StreamBuildError::Invalid(
                "max_points_per_record must be greater than zero",
            ));
        }
        if self.opts.request_dispatcher_tasks == 0 {
            return Err(StreamBuildError::Invalid(
                "request_dispatcher_tasks must be greater than zero",
            ));
        }

        let clients = self.clients()?;
        let core_consumer = self.core_consumer(clients.as_ref());
        let fallback_consumer = self.fallback_consumer()?;
        let file_consumer = self.file_consumer()?;
        let close_action = self.close_action(
            clients,
            fallback_consumer.as_ref().map(AvroFileConsumer::path),
        );

        let stream = match (core_consumer, file_consumer, fallback_consumer) {
            (None, None, _) | (Some(_), Some(_), Some(_)) => {
                unreachable!("target combination was validated")
            }
            (Some(core), None, None) => self.into_stream(core),
            (Some(core), None, Some(fallback)) => {
                self.into_stream(RequestConsumerWithFallback::new(core, fallback))
            }
            (None, Some(file), None) => self.into_stream(file),
            (None, Some(file), Some(fallback)) => {
                // todo: should this even be supported?
                self.into_stream(RequestConsumerWithFallback::new(file, fallback))
            }
            (Some(core), Some(file), None) => {
                self.into_stream(DualWriteRequestConsumer::new(core, file))
            }
        };

        Ok(match close_action {
            Some(close_action) => stream.with_close_action(close_action),
            None => stream,
        })
    }

    fn clients(&self) -> Result<Option<NominalApiClients>, StreamBuildError> {
        if self.stream_to_core.is_none() {
            return Ok(None);
        }
        let url = self.opts.base_api_url.as_str();
        let parsed = url
            .parse::<url::Url>()
            .map_err(|source| StreamBuildError::InvalidUrl {
                url: url.to_string(),
                source,
            })?;
        NominalApiClients::try_from_url(parsed, &self.opts.user_agent)
            .map(Some)
            .map_err(|e| StreamBuildError::Client(describe_request_error(&e)))
    }

    fn core_consumer(
        &self,
        clients: Option<&NominalApiClients>,
    ) -> Option<NominalCoreConsumer<BearerToken>> {
        let (auth_provider, dataset, handle) = self.stream_to_core.as_ref()?;
        Some(
            NominalCoreConsumer::new(
                clients?.clone(),
                handle.clone(),
                auth_provider.clone(),
                dataset.clone(),
            )
            .with_track_metrics(self.opts.track_metrics)
            .with_additional_metric_channels(self.opts.additional_metric_channels.iter().cloned()),
        )
    }

    fn close_action(
        &self,
        clients: Option<NominalApiClients>,
        fallback_path: Option<&std::path::Path>,
    ) -> Option<CloseAction> {
        let handler: Arc<dyn CloseHandler> = match self.on_close.as_ref()? {
            OnClose::Handler(handler) => handler.clone(),
            OnClose::Upload(opts) => {
                let (auth_provider, _, handle) = self.stream_to_core.as_ref()?;
                Arc::new(UploadOnClose::new(
                    clients?,
                    handle.clone(),
                    auth_provider.clone(),
                    opts.clone(),
                ))
            }
        };
        let files = fallback_path
            .map(|path| StreamFile::new(path, StreamFileKind::FailedRequests, self.dataset_rid()))
            .into_iter()
            .collect();
        Some(CloseAction { files, handler })
    }

    fn dataset_rid(&self) -> Option<ResourceIdentifier> {
        self.stream_to_core.as_ref().map(|(_, rid, _)| rid.clone())
    }

    fn file_consumer(&self) -> Result<Option<AvroFileConsumer>, StreamBuildError> {
        self.stream_to_file
            .as_ref()
            .map(|path| {
                AvroFileConsumer::new_with_full_path(path, true, self.dataset_rid())
                    .map_err(|source| StreamBuildError::file(path, source))
            })
            .transpose()
    }

    fn fallback_consumer(&self) -> Result<Option<AvroFileConsumer>, StreamBuildError> {
        self.file_fallback
            .as_ref()
            .map(|path| {
                let path = with_start_time(path);
                let consumer = AvroFileConsumer::new_lazy(&path, self.dataset_rid())
                    .map_err(|source| StreamBuildError::file(&path, source))?;
                info!("failed requests will be written to {}", path.display());
                Ok(consumer)
            })
            .transpose()
    }

    fn into_stream<C: WriteRequestConsumer + 'static>(self, consumer: C) -> NominalDatasetStream {
        let mut listeners = self.listeners;
        listeners.push(Arc::new(LoggingListener));
        let listening_consumer = ListeningWriteRequestConsumer::new(consumer, listeners);
        NominalDatasetStream::new_with_consumer(listening_consumer, self.opts)
    }
}

// for backcompat, new code should use NominalDatasetStream
#[deprecated]
pub type NominalDatasourceStream = NominalDatasetStream;

pub struct NominalDatasetStream {
    opts: NominalStreamOpts,
    running: Arc<AtomicBool>,
    unflushed_points: Arc<AtomicUsize>,
    primary_buffer: Arc<SeriesBuffer>,
    secondary_buffer: Arc<SeriesBuffer>,
    primary_handle: thread::JoinHandle<()>,
    secondary_handle: thread::JoinHandle<()>,
    dispatcher_handles: Vec<thread::JoinHandle<()>>,
    close_action: Option<CloseAction>,
    /// Records the total time spent processing batches on background threads.
    ///
    /// This field is only available when the `instrument` feature is enabled.
    /// This field is *not* SemVer-compliant -- it may be removed during a minor version bump.
    /// This is intended only for use in benchmarks.
    #[cfg(feature = "instrument")]
    pub batch_processor_ns: Arc<AtomicU64>,
    /// Records the total time dispatching batched points on background threads.
    ///
    /// This field is only available when the `instrument` feature is enabled.
    /// This field is *not* SemVer-compliant -- it may be removed during a minor version bump.
    /// This is intended only for use in benchmarks.
    #[cfg(feature = "instrument")]
    pub dispatcher_ns: Arc<AtomicU64>,
}

impl NominalDatasetStream {
    pub fn builder() -> NominalDatasetStreamBuilder {
        NominalDatasetStreamBuilder::new()
    }

    /// # Panics
    /// Panics if `opts.max_points_per_record` or `opts.request_dispatcher_tasks` is zero.
    pub fn new_with_consumer<C: WriteRequestConsumer + 'static>(
        consumer: C,
        opts: NominalStreamOpts,
    ) -> Self {
        assert!(
            opts.max_points_per_record > 0,
            "max_points_per_record must be greater than zero"
        );
        assert!(
            opts.request_dispatcher_tasks > 0,
            "request_dispatcher_tasks must be greater than zero"
        );
        let primary_buffer = Arc::new(SeriesBuffer::new(opts.max_points_per_record));
        let secondary_buffer = Arc::new(SeriesBuffer::new(opts.max_points_per_record));

        let (request_tx, request_rx) =
            crossbeam_channel::bounded::<(WriteRequestNominal, usize)>(opts.max_buffered_requests);

        let running = Arc::new(AtomicBool::new(true));
        let unflushed_points = Arc::new(AtomicUsize::new(0));

        #[cfg(feature = "instrument")]
        let batch_processor_ns = Arc::new(AtomicU64::new(0));
        #[cfg(feature = "instrument")]
        let dispatcher_ns = Arc::new(AtomicU64::new(0));

        let primary_handle = thread::Builder::new()
            .name("nmstream_primary".to_string())
            .spawn({
                let points_buffer = Arc::clone(&primary_buffer);
                let running = running.clone();
                let tx = request_tx.clone();
                #[cfg(feature = "instrument")]
                let bp_ns = Arc::clone(&batch_processor_ns);
                move || {
                    batch_processor(
                        running,
                        points_buffer,
                        tx,
                        opts.max_request_delay,
                        #[cfg(feature = "instrument")]
                        bp_ns,
                    );
                }
            })
            .unwrap();

        let secondary_handle = thread::Builder::new()
            .name("nmstream_secondary".to_string())
            .spawn({
                let secondary_buffer = Arc::clone(&secondary_buffer);
                let running = running.clone();
                #[cfg(feature = "instrument")]
                let bp_ns = Arc::clone(&batch_processor_ns);
                move || {
                    batch_processor(
                        running,
                        secondary_buffer,
                        request_tx,
                        opts.max_request_delay,
                        #[cfg(feature = "instrument")]
                        bp_ns,
                    );
                }
            })
            .unwrap();

        let consumer = Arc::new(consumer);

        let mut dispatcher_handles = Vec::with_capacity(opts.request_dispatcher_tasks);
        for i in 0..opts.request_dispatcher_tasks {
            let dispatcher = thread::Builder::new()
                .name(format!("nmstream_dispatch_{i}"))
                .spawn({
                    let running = Arc::clone(&running);
                    let unflushed_points = Arc::clone(&unflushed_points);
                    let rx = request_rx.clone();
                    let consumer = consumer.clone();
                    #[cfg(feature = "instrument")]
                    let disp_ns = Arc::clone(&dispatcher_ns);
                    move || {
                        debug!("starting request dispatcher #{}", i);
                        request_dispatcher(
                            running,
                            unflushed_points,
                            rx,
                            consumer,
                            #[cfg(feature = "instrument")]
                            disp_ns,
                        );
                    }
                })
                .unwrap();
            dispatcher_handles.push(dispatcher);
        }

        NominalDatasetStream {
            opts,
            running,
            unflushed_points,
            primary_buffer,
            secondary_buffer,
            primary_handle,
            secondary_handle,
            dispatcher_handles,
            close_action: None,
            #[cfg(feature = "instrument")]
            batch_processor_ns,
            #[cfg(feature = "instrument")]
            dispatcher_ns,
        }
    }

    pub(crate) fn with_close_action(mut self, close_action: CloseAction) -> Self {
        self.close_action = Some(close_action);
        self
    }

    pub fn double_writer(&self, channel_descriptor: ChannelDescriptor) -> NominalDoubleWriter<'_> {
        NominalDoubleWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn string_writer(&self, channel_descriptor: ChannelDescriptor) -> NominalStringWriter<'_> {
        NominalStringWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn integer_writer(
        &self,
        channel_descriptor: ChannelDescriptor,
    ) -> NominalIntegerWriter<'_> {
        NominalIntegerWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn uint64_writer(&self, channel_descriptor: ChannelDescriptor) -> NominalUint64Writer<'_> {
        NominalUint64Writer {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn struct_writer(&self, channel_descriptor: ChannelDescriptor) -> NominalStructWriter<'_> {
        NominalStructWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn double_array_writer(
        &self,
        channel_descriptor: ChannelDescriptor,
    ) -> NominalDoubleArrayWriter<'_> {
        NominalDoubleArrayWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn string_array_writer(
        &self,
        channel_descriptor: ChannelDescriptor,
    ) -> NominalStringArrayWriter<'_> {
        NominalStringArrayWriter {
            writer: NominalChannelWriter::new(self, channel_descriptor),
        }
    }

    pub fn enqueue(&self, channel_descriptor: &ChannelDescriptor, new_points: impl IntoPoints) {
        let new_points = new_points.into_points();
        let new_count = points_len(&new_points);

        self.when_capacity(new_count, |mut sb| {
            sb.extend(channel_descriptor, new_points)
        });
    }

    /// Enqueues points for many channels, blocking while both buffers are full.
    ///
    /// This reserves capacity and takes the buffer lock once per batch, where the equivalent run of
    /// [`enqueue`](Self::enqueue) calls would do both once per channel. For a wide record --
    /// thousands of channels sharing a timestamp -- that is the difference between one buffer
    /// insertion and thousands of them.
    ///
    /// A batch larger than `max_points_per_record` is admitted in groups of channel entries.
    /// An individual oversized entry is admitted whole; the background processor splits output
    /// requests to the configured limit. Fitting buffered records are sent unchanged. Concurrent
    /// producers can overfill a buffer, in which case even a fitting batch may span requests.
    pub fn enqueue_many(&self, entries: Vec<(ChannelDescriptor, PointsType)>) {
        let total: usize = entries.iter().map(|(_, points)| points_len(points)).sum();

        if total <= self.opts.max_points_per_record {
            self.enqueue_chunk(entries, total);
            return;
        }

        let mut chunk: Vec<(ChannelDescriptor, PointsType)> = Vec::new();
        let mut chunk_count = 0;

        for (channel_descriptor, points) in entries {
            let count = points_len(&points);

            if chunk_count > 0 && chunk_count + count > self.opts.max_points_per_record {
                self.enqueue_chunk(std::mem::take(&mut chunk), chunk_count);
                chunk_count = 0;
            }

            // A single entry over the limit still goes through whole: the buffer admits an oversized
            // batch into an empty buffer. The background processor splits output requests.
            chunk_count += count;
            chunk.push((channel_descriptor, points));
        }

        if !chunk.is_empty() {
            self.enqueue_chunk(chunk, chunk_count);
        }
    }

    fn enqueue_chunk(&self, entries: Vec<(ChannelDescriptor, PointsType)>, new_count: usize) {
        self.when_capacity(new_count, move |mut sb| {
            for (channel_descriptor, points) in entries {
                sb.extend(&channel_descriptor, points)
            }
        });
    }

    fn when_capacity(&self, new_count: usize, callback: impl FnOnce(SeriesBufferGuard)) {
        self.unflushed_points
            .fetch_add(new_count, Ordering::Release);

        if self.primary_buffer.has_capacity(new_count) {
            debug!("adding {} points to primary buffer", new_count);
            callback(self.primary_buffer.lock());
        } else if self.secondary_buffer.has_capacity(new_count) {
            // primary buffer is definitely full
            self.primary_handle.thread().unpark();
            debug!("adding {} points to secondary buffer", new_count);
            callback(self.secondary_buffer.lock());
        } else {
            let buf = if self.primary_buffer < self.secondary_buffer {
                debug!("waiting for primary buffer to flush to append {new_count} points...");
                self.primary_handle.thread().unpark();
                &self.primary_buffer
            } else {
                debug!("waiting for secondary buffer to flush to append {new_count} points...");
                self.secondary_handle.thread().unpark();
                &self.secondary_buffer
            };

            buf.on_notify(callback);
        }
    }
}

pub struct NominalChannelWriter<'ds, T>
where
    Vec<T>: IntoPoints,
{
    channel: ChannelDescriptor,
    stream: &'ds NominalDatasetStream,
    last_flushed_at: Instant,
    unflushed: Vec<T>,
}

impl<T> NominalChannelWriter<'_, T>
where
    Vec<T>: IntoPoints,
{
    fn new(
        stream: &NominalDatasetStream,
        channel: ChannelDescriptor,
    ) -> NominalChannelWriter<'_, T> {
        NominalChannelWriter {
            channel,
            stream,
            last_flushed_at: Instant::now(),
            unflushed: vec![],
        }
    }

    fn push_point(&mut self, point: T) {
        self.unflushed.push(point);
        if self.unflushed.len() >= self.stream.opts.max_points_per_record
            || self.last_flushed_at.elapsed() > self.stream.opts.max_request_delay
        {
            debug!(
                "conditionally flushing {:?}, ({} points, {:?} since last)",
                self.channel,
                self.unflushed.len(),
                self.last_flushed_at.elapsed()
            );
            self.flush();
        }
    }

    fn flush(&mut self) {
        if self.unflushed.is_empty() {
            return;
        }
        debug!(
            "flushing writer for {:?} with {} points",
            self.channel,
            self.unflushed.len()
        );
        self.stream.when_capacity(self.unflushed.len(), |mut buf| {
            let to_flush = std::mem::take(&mut self.unflushed);
            buf.extend(&self.channel, to_flush);
            self.last_flushed_at = Instant::now();
        })
    }
}

impl<T> Drop for NominalChannelWriter<'_, T>
where
    Vec<T>: IntoPoints,
{
    fn drop(&mut self) {
        debug!("flushing then dropping writer for: {:?}", self.channel);
        self.flush();
    }
}

pub struct NominalDoubleWriter<'ds> {
    writer: NominalChannelWriter<'ds, DoublePoint>,
}

impl NominalDoubleWriter<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: f64) {
        self.writer.push_point(DoublePoint {
            timestamp: Some(timestamp.into_timestamp()),
            value,
        });
    }
}

pub struct NominalIntegerWriter<'ds> {
    writer: NominalChannelWriter<'ds, IntegerPoint>,
}

impl NominalIntegerWriter<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: i64) {
        self.writer.push_point(IntegerPoint {
            timestamp: Some(timestamp.into_timestamp()),
            value,
        });
    }
}

pub struct NominalUint64Writer<'ds> {
    writer: NominalChannelWriter<'ds, Uint64Point>,
}

impl NominalUint64Writer<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: u64) {
        self.writer.push_point(Uint64Point {
            timestamp: Some(timestamp.into_timestamp()),
            value,
        });
    }
}

pub struct NominalStringWriter<'ds> {
    writer: NominalChannelWriter<'ds, StringPoint>,
}

impl NominalStringWriter<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: impl Into<String>) {
        self.writer.push_point(StringPoint {
            timestamp: Some(timestamp.into_timestamp()),
            value: value.into(),
        });
    }
}

pub struct NominalStructWriter<'ds> {
    writer: NominalChannelWriter<'ds, StructPoint>,
}

impl NominalStructWriter<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: impl Into<String>) {
        self.writer.push_point(StructPoint {
            timestamp: Some(timestamp.into_timestamp()),
            json_string: value.into(),
        });
    }
}

pub struct NominalDoubleArrayWriter<'ds> {
    writer: NominalChannelWriter<'ds, DoubleArrayPoint>,
}

impl NominalDoubleArrayWriter<'_> {
    pub fn push(&mut self, timestamp: impl IntoTimestamp, value: Vec<f64>) {
        self.writer.push_point(DoubleArrayPoint {
            timestamp: Some(timestamp.into_timestamp()),
            value,
        });
    }
}

pub struct NominalStringArrayWriter<'ds> {
    writer: NominalChannelWriter<'ds, StringArrayPoint>,
}

impl NominalStringArrayWriter<'_> {
    pub fn push(
        &mut self,
        timestamp: impl IntoTimestamp,
        value: impl IntoIterator<Item = impl Into<String>>,
    ) {
        self.writer.push_point(StringArrayPoint {
            timestamp: Some(timestamp.into_timestamp()),
            value: value.into_iter().map(Into::into).collect(),
        });
    }
}

struct SeriesBuffer {
    points: Mutex<HashMap<ChannelDescriptor, PointsType>>,
    /// The total number of data points in the buffer.
    ///
    /// To ensure that `count` stays in sync with the contents of the `HashMap`,
    /// only update `count` through the `SeriesBufferGuard`.
    count: AtomicUsize,
    flush_time: AtomicU64,
    condvar: Condvar,
    max_capacity: usize,
}

struct SeriesBufferGuard<'sb> {
    sb: MutexGuard<'sb, HashMap<ChannelDescriptor, PointsType>>,
    count: &'sb AtomicUsize,
}

impl SeriesBufferGuard<'_> {
    fn extend(&mut self, channel_descriptor: &ChannelDescriptor, points: impl IntoPoints) {
        let points = points.into_points();
        let new_point_count = points_len(&points);

        // An entry without points would make the map non-empty while the count stays zero, and
        // `count` is what decides whether the buffer is flushed.
        if new_point_count == 0 {
            return;
        }

        if let Some(existing) = self.sb.get_mut(channel_descriptor) {
            match (existing, points) {
                (PointsType::DoublePoints(existing), PointsType::DoublePoints(new)) => {
                    existing.points.extend(new.points)
                }
                (PointsType::StringPoints(existing), PointsType::StringPoints(new)) => {
                    existing.points.extend(new.points)
                }
                (PointsType::IntegerPoints(existing), PointsType::IntegerPoints(new)) => {
                    existing.points.extend(new.points)
                }
                (
                    PointsType::ArrayPoints(ArrayPoints {
                        array_type: Some(ArrayType::DoubleArrayPoints(existing)),
                    }),
                    PointsType::ArrayPoints(ArrayPoints {
                        array_type: Some(ArrayType::DoubleArrayPoints(new)),
                    }),
                ) => existing.points.extend(new.points),
                (PointsType::Uint64Points(existing), PointsType::Uint64Points(new)) => {
                    existing.points.extend(new.points)
                }
                (
                    PointsType::ArrayPoints(ArrayPoints {
                        array_type: Some(ArrayType::StringArrayPoints(existing)),
                    }),
                    PointsType::ArrayPoints(ArrayPoints {
                        array_type: Some(ArrayType::StringArrayPoints(new)),
                    }),
                ) => existing.points.extend(new.points),
                (
                    PointsType::ArrayPoints(ArrayPoints { array_type: None }),
                    PointsType::ArrayPoints(ArrayPoints { array_type: None }),
                ) => {}
                (PointsType::StructPoints(existing), PointsType::StructPoints(new)) => {
                    existing.points.extend(new.points);
                }
                // this is hideous, but exhaustive matching is good to avoid future errors
                (
                    PointsType::DoublePoints(_),
                    PointsType::IntegerPoints(_)
                    | PointsType::Uint64Points(_)
                    | PointsType::StringPoints(_)
                    | PointsType::ArrayPoints(_)
                    | PointsType::StructPoints(_),
                )
                | (
                    PointsType::StringPoints(_),
                    PointsType::DoublePoints(_)
                    | PointsType::IntegerPoints(_)
                    | PointsType::Uint64Points(_)
                    | PointsType::ArrayPoints(_)
                    | PointsType::StructPoints(_),
                )
                | (
                    PointsType::IntegerPoints(_),
                    PointsType::DoublePoints(_)
                    | PointsType::Uint64Points(_)
                    | PointsType::StringPoints(_)
                    | PointsType::ArrayPoints(_)
                    | PointsType::StructPoints(_),
                )
                | (
                    PointsType::ArrayPoints(_),
                    PointsType::DoublePoints(_)
                    | PointsType::Uint64Points(_)
                    | PointsType::StringPoints(_)
                    | PointsType::IntegerPoints(_)
                    | PointsType::StructPoints(_),
                )
                | (
                    PointsType::ArrayPoints(ArrayPoints {
                        array_type: Some(_),
                    }),
                    PointsType::ArrayPoints(ArrayPoints { array_type: None }),
                )
                | (
                    PointsType::ArrayPoints(ArrayPoints { array_type: None }),
                    PointsType::ArrayPoints(ArrayPoints {
                        array_type: Some(_),
                    }),
                )
                | (
                    PointsType::ArrayPoints(ArrayPoints {
                        array_type: Some(ArrayType::DoubleArrayPoints(_)),
                    }),
                    PointsType::ArrayPoints(ArrayPoints {
                        array_type: Some(ArrayType::StringArrayPoints(_)),
                    }),
                )
                | (
                    PointsType::ArrayPoints(ArrayPoints {
                        array_type: Some(ArrayType::StringArrayPoints(_)),
                    }),
                    PointsType::ArrayPoints(ArrayPoints {
                        array_type: Some(ArrayType::DoubleArrayPoints(_)),
                    }),
                )
                | (
                    PointsType::Uint64Points(_),
                    PointsType::IntegerPoints(_)
                    | PointsType::StringPoints(_)
                    | PointsType::DoublePoints(_)
                    | PointsType::ArrayPoints(_)
                    | PointsType::StructPoints(_),
                )
                | (
                    PointsType::StructPoints(_),
                    PointsType::DoublePoints(_)
                    | PointsType::Uint64Points(_)
                    | PointsType::StringPoints(_)
                    | PointsType::IntegerPoints(_)
                    | PointsType::ArrayPoints(_),
                ) => {
                    // todo: improve error
                    panic!("mismatched types");
                }
            }
        } else {
            self.sb.insert(channel_descriptor.clone(), points);
        }

        self.count.fetch_add(new_point_count, Ordering::Release);
    }
}

impl PartialEq for SeriesBuffer {
    fn eq(&self, other: &Self) -> bool {
        self.flush_time.load(Ordering::Acquire) == other.flush_time.load(Ordering::Acquire)
    }
}

impl PartialOrd for SeriesBuffer {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        let flush_time = self.flush_time.load(Ordering::Acquire);
        let other_flush_time = other.flush_time.load(Ordering::Acquire);
        flush_time.partial_cmp(&other_flush_time)
    }
}

impl SeriesBuffer {
    fn new(capacity: usize) -> Self {
        Self {
            points: Mutex::new(HashMap::new()),
            count: AtomicUsize::new(0),
            flush_time: AtomicU64::new(0),
            condvar: Condvar::new(),
            max_capacity: capacity,
        }
    }

    /// Checks if the buffer has enough capacity to add new points.
    /// Note that the buffer can be larger than MAX_POINTS_PER_RECORD if a single batch of points
    /// larger than MAX_POINTS_PER_RECORD is inserted while the buffer is empty. Output request
    /// splitting is handled separately by the background processor.
    fn has_capacity(&self, new_points_count: usize) -> bool {
        let count = self.count.load(Ordering::Acquire);
        count == 0 || count + new_points_count <= self.max_capacity
    }

    fn lock(&self) -> SeriesBufferGuard<'_> {
        SeriesBufferGuard {
            sb: self.points.lock(),
            count: &self.count,
        }
    }

    /// Takes the buffered points and their count, leaving an empty map in the buffer.
    fn take(&self) -> (usize, HashMap<ChannelDescriptor, PointsType>) {
        let mut points = self.lock();
        self.flush_time.store(
            UNIX_EPOCH.elapsed().unwrap().as_nanos() as u64,
            Ordering::Release,
        );
        let taken = std::mem::take(&mut *points.sb);
        (points.count.swap(0, Ordering::AcqRel), taken)
    }

    fn is_empty(&self) -> bool {
        self.count() == 0
    }

    fn count(&self) -> usize {
        self.count.load(Ordering::Acquire)
    }

    fn on_notify(&self, on_notify: impl FnOnce(SeriesBufferGuard)) {
        let mut points_lock = self.points.lock();
        // The buffer could have been emptied since we checked the count, and only a non-zero count
        // makes the processor flush and notify, so waiting on anything else can block forever.
        // A zero-point entry leaves the map non-empty with a count of zero.
        if !self.is_empty() {
            self.condvar.wait(&mut points_lock);
        } else {
            debug!("buffer emptied since last check, skipping condvar wait");
        }
        on_notify(SeriesBufferGuard {
            sb: points_lock,
            count: &self.count,
        });
    }

    fn notify(&self) -> bool {
        self.condvar.notify_one()
    }
}

/// Converts taken points into protobuf series.
fn into_series(points: HashMap<ChannelDescriptor, PointsType>) -> Vec<Series> {
    points
        .into_iter()
        .map(|(ChannelDescriptor { name, tags }, points)| {
            let channel = Channel { name };
            let points_obj = Points {
                points_type: Some(points),
            };
            Series {
                channel: Some(channel),
                // the protobuf `Series` owns its tags, so the shared map is copied out here --
                // once per channel per flush, rather than once per channel per write
                tags: tags
                    .map(|tags| {
                        tags.iter()
                            .map(|(key, value)| (key.clone(), value.clone()))
                            .collect()
                    })
                    .unwrap_or_default(),
                points: Some(points_obj),
            }
        })
        .collect()
}

fn batch_processor(
    running: Arc<AtomicBool>,
    points_buffer: Arc<SeriesBuffer>,
    request_chan: crossbeam_channel::Sender<(WriteRequestNominal, usize)>,
    max_request_delay: Duration,
    #[cfg(feature = "instrument")] bp_ns: Arc<AtomicU64>,
) {
    loop {
        debug!("starting processor loop");
        // Read the flag before the count: once `running` is false no more points arrive, so an
        // empty buffer observed afterwards stays empty.
        let still_running = running.load(Ordering::Acquire);
        if points_buffer.is_empty() {
            if !still_running {
                debug!("batch processor thread exiting due to running flag");
                drop(request_chan);
                break;
            } else {
                debug!("empty points buffer, waiting");
                thread::park_timeout(max_request_delay);
            }
            continue;
        }

        #[cfg(feature = "instrument")]
        let t = Instant::now();

        let (point_count, points) = points_buffer.take();

        if points_buffer.notify() {
            debug!("notified one waiting thread after clearing points buffer");
        }

        let series = into_series(points);

        for_each_record(
            series,
            point_count,
            points_buffer.max_capacity,
            |series, count| {
                let request = WriteRequestNominal {
                    series,
                    session_name: None,
                };
                if let Err(error) = request_chan.send((request, count)) {
                    error!("failed to send request to dispatcher: {error}");
                }
            },
        );

        #[cfg(feature = "instrument")]
        bp_ns.fetch_add(t.elapsed().as_nanos() as u64, Ordering::Relaxed);

        // Drain without the flush delay during shutdown.
        if running.load(Ordering::Acquire) {
            thread::park_timeout(max_request_delay);
        }
    }
    debug!("batch processor thread exiting");
}

impl Drop for NominalDatasetStream {
    fn drop(&mut self) {
        debug!("starting drop for NominalDatasetStream");
        self.running.store(false, Ordering::Release);
        // Wake sleeping workers to flush pending points and exit.
        self.primary_handle.thread().unpark();
        self.secondary_handle.thread().unpark();
        loop {
            let count = self.unflushed_points.load(Ordering::Acquire);
            if count == 0 {
                break;
            }
            debug!(
                "waiting for all points to be flushed before dropping stream, {count} points remaining",
            );
            // todo: reduce this + give up after some maximum timeout is reached
            thread::sleep(Duration::from_millis(50));
        }

        if let Some(close_action) = self.close_action.take() {
            // Dispatchers own the consumer; once they exit, its files are flushed and closed.
            for dispatcher in self.dispatcher_handles.drain(..) {
                if dispatcher.join().is_err() {
                    error!("request dispatcher panicked");
                }
            }
            close_action.run();
        }
    }
}

fn request_dispatcher<C: WriteRequestConsumer + 'static>(
    running: Arc<AtomicBool>,
    unflushed_points: Arc<AtomicUsize>,
    request_rx: crossbeam_channel::Receiver<(WriteRequestNominal, usize)>,
    consumer: Arc<C>,
    #[cfg(feature = "instrument")] disp_ns: Arc<AtomicU64>,
) {
    let mut total_request_time = 0;
    loop {
        match request_rx.recv() {
            Ok((request, point_count)) => {
                debug!("received writerequest from channel");
                let req_start = Instant::now();
                match consumer.consume(&request) {
                    Ok(_) => {
                        let time = req_start.elapsed().as_millis();
                        debug!("request of {} points sent in {} ms", point_count, time);
                        total_request_time += time as u64;
                    }
                    Err(e) => {
                        error!("Failed to send request: {e:?}");
                    }
                }
                #[cfg(feature = "instrument")]
                disp_ns.fetch_add(req_start.elapsed().as_nanos() as u64, Ordering::Relaxed);
                unflushed_points.fetch_sub(point_count, Ordering::Release);

                // Read the flag before the count, as in `batch_processor`: a count of zero read
                // before `running` could miss points enqueued just before the stream was dropped.
                if !running.load(Ordering::Acquire) && unflushed_points.load(Ordering::Acquire) == 0
                {
                    debug!("all points flushed, closing dispatcher thread");
                    // notify the processor thread that all points have been flushed
                    drop(request_rx);
                    break;
                }
            }
            Err(e) => {
                debug!("request channel closed, exiting dispatcher thread. info: '{e}'");
                break;
            }
        }
    }
    debug!(
        "request dispatcher thread exiting. total request time: {}",
        total_request_time
    );
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod flow_control_tests;
