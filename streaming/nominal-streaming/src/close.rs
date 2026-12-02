//! Handling the files a [`NominalDatasetStream`](crate::stream::NominalDatasetStream) leaves
//! behind when it closes.
//!
//! A stream can write data to local files instead of delivering it live: with
//! [`with_file_fallback`](crate::stream::NominalDatasetStreamBuilder::with_file_fallback),
//! requests that fail or time out are written to an avro file. A [`CloseHandler`] receives
//! those files once the stream has closed and decides what happens to them.
//! [`UploadOnClose`] uploads them to Nominal and ingests them into the stream's dataset.

use std::error::Error;
use std::fmt::Debug;
use std::fmt::Formatter;
use std::path::Path;
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::Duration;

use conjure_object::BearerToken;
use conjure_object::ResourceIdentifier;
use tracing::debug;
use tracing::error;
use tracing::info;

use crate::client::NominalApiClients;
use crate::types::AuthProvider;
use crate::upload::FileObjectStoreUploader;
use crate::upload::UploaderOpts;

pub type CloseError = Box<dyn Error + Send + Sync>;

/// Why a stream wrote a file instead of delivering the data live.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
#[non_exhaustive]
pub enum StreamFileKind {
    /// Requests the stream could not deliver, written by the file fallback. This includes
    /// requests that failed after retries and requests that timed out.
    FailedRequests,
}

/// An avro file a stream wrote, in the format of
/// [`AvroFileConsumer`](crate::consumer::AvroFileConsumer).
#[derive(Debug, Clone, PartialEq, Eq)]
#[non_exhaustive]
pub struct StreamFile {
    pub path: PathBuf,
    pub kind: StreamFileKind,
    /// The dataset the stream was writing to, if it was streaming to Nominal.
    pub dataset_rid: Option<ResourceIdentifier>,
}

impl StreamFile {
    pub fn new(
        path: impl Into<PathBuf>,
        kind: StreamFileKind,
        dataset_rid: Option<ResourceIdentifier>,
    ) -> Self {
        Self {
            path: path.into(),
            kind,
            dataset_rid,
        }
    }
}

/// Runs once when a stream closes.
///
/// It is called after every buffered point has been delivered or written to a file, and after
/// those files are closed. `files` holds only files that contain data, so it is empty when the
/// stream wrote nothing locally.
///
/// It runs on a dedicated thread, so it may block on a tokio runtime even when the stream is
/// dropped from async code. Dropping the stream waits for it to return; bound its run time.
pub trait CloseHandler: Send + Sync + Debug {
    fn on_close(&self, files: &[StreamFile]) -> Result<(), CloseError>;
}

/// Configuration for [`UploadOnClose`].
///
/// Marked `#[non_exhaustive]` so new options can be added without a breaking change.
/// Construct with [`UploadOnCloseOpts::default`] and customise via the `with_*` methods.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct UploadOnCloseOpts {
    /// Upper bound on the time spent uploading and ingesting all files when the stream closes.
    /// Files that are not ingested in time stay on disk.
    pub timeout: Duration,
    /// Delete each file once Nominal has accepted it for ingest. Off by default.
    pub delete_after_ingest: bool,
    pub uploader: UploaderOpts,
}

impl Default for UploadOnCloseOpts {
    fn default() -> Self {
        Self {
            timeout: Duration::from_secs(300),
            delete_after_ingest: false,
            uploader: UploaderOpts::default(),
        }
    }
}

impl UploadOnCloseOpts {
    pub fn with_timeout(mut self, timeout: Duration) -> Self {
        self.timeout = timeout;
        self
    }

    pub fn with_delete_after_ingest(mut self, delete_after_ingest: bool) -> Self {
        self.delete_after_ingest = delete_after_ingest;
        self
    }

    pub fn with_uploader_opts(mut self, uploader: UploaderOpts) -> Self {
        self.uploader = uploader;
        self
    }
}

/// A [`CloseHandler`] that uploads each file to Nominal and ingests it into the file's dataset.
///
/// A file that fails to upload or ingest is left on disk and logged with its path. The handler
/// still attempts the remaining files, then reports every failure in its error.
#[derive(Clone)]
pub struct UploadOnClose<A: AuthProvider> {
    uploader: FileObjectStoreUploader,
    handle: tokio::runtime::Handle,
    auth_provider: A,
    opts: UploadOnCloseOpts,
}

impl<A: AuthProvider> Debug for UploadOnClose<A> {
    fn fmt(&self, f: &mut Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("UploadOnClose")
            .field("opts", &self.opts)
            .finish()
    }
}

impl<A: AuthProvider> UploadOnClose<A> {
    /// Uploads through `clients` on the runtime behind `handle`. The upload's workspace is
    /// `auth_provider`'s workspace, or the caller's default workspace when it has none.
    pub fn new(
        clients: NominalApiClients,
        handle: tokio::runtime::Handle,
        auth_provider: A,
        opts: UploadOnCloseOpts,
    ) -> Self {
        let uploader = FileObjectStoreUploader::new(
            clients.upload,
            clients.ingest,
            reqwest::Client::new(),
            handle.clone(),
            opts.uploader.clone(),
        );
        Self {
            uploader,
            handle,
            auth_provider,
            opts,
        }
    }

    async fn ingest_all(
        &self,
        token: &BearerToken,
        files: &[StreamFile],
    ) -> Result<(), CloseError> {
        let mut failed = Vec::new();
        for file in files {
            if let Err(e) = self.ingest(token, file).await {
                error!(
                    "failed to upload {} on close, leaving it in place: {e}",
                    file.path.display()
                );
                failed.push(file.path.display().to_string());
            }
        }
        if failed.is_empty() {
            Ok(())
        } else {
            Err(format!(
                "{} of {} files were not ingested: {}",
                failed.len(),
                files.len(),
                failed.join(", ")
            )
            .into())
        }
    }

    async fn ingest(&self, token: &BearerToken, file: &StreamFile) -> Result<(), CloseError> {
        let dataset_rid = file
            .dataset_rid
            .clone()
            .ok_or("the file has no dataset to ingest into")?;
        let s3_path = self
            .uploader
            .upload_file(token, &file.path, self.auth_provider.workspace_rid())
            .await?;
        let response = self
            .uploader
            .ingest_avro(token, &s3_path, dataset_rid.clone())
            .await?;
        info!(
            "uploaded {} and started ingest into {dataset_rid} (job {})",
            file.path.display(),
            response
                .ingest_job_rid()
                .map_or_else(|| "unknown".to_string(), |rid| rid.to_string()),
        );
        if self.opts.delete_after_ingest {
            std::fs::remove_file(&file.path)?;
            debug!("removed {}", file.path.display());
        }
        Ok(())
    }
}

impl<A: AuthProvider + 'static> CloseHandler for UploadOnClose<A> {
    fn on_close(&self, files: &[StreamFile]) -> Result<(), CloseError> {
        if files.is_empty() {
            return Ok(());
        }
        let token = self
            .auth_provider
            .token()
            .ok_or("no auth token available to upload files")?;
        let timeout = self.opts.timeout;
        self.handle
            .block_on(async { tokio::time::timeout(timeout, self.ingest_all(&token, files)).await })
            .unwrap_or_else(|_| {
                let paths: Vec<_> = files.iter().map(|f| f.path.display().to_string()).collect();
                Err(format!(
                    "timed out after {timeout:?} uploading files; any not yet ingested are left in place: {}",
                    paths.join(", ")
                )
                .into())
            })
    }
}

/// The files a stream hands to its handler when it closes.
pub(crate) struct CloseAction {
    pub(crate) files: Vec<StreamFile>,
    pub(crate) handler: Arc<dyn CloseHandler>,
}

impl CloseAction {
    /// Runs the handler on its own thread so it can block on a runtime even when the stream is
    /// dropped from inside one.
    pub(crate) fn run(self) {
        let files: Vec<StreamFile> = self
            .files
            .into_iter()
            .filter(|file| holds_data(&file.path))
            .collect();
        let handler = self.handler;
        let outcome = thread::Builder::new()
            .name("nmstream_close".to_string())
            .spawn(move || handler.on_close(&files))
            .map(|thread| thread.join());
        match outcome {
            Ok(Ok(Ok(()))) => debug!("close handler finished"),
            Ok(Ok(Err(e))) => error!("close handler failed: {e}"),
            Ok(Err(_)) => error!("close handler panicked"),
            Err(e) => error!("failed to start close handler thread: {e}"),
        }
    }
}

fn holds_data(path: &Path) -> bool {
    std::fs::metadata(path).is_ok_and(|metadata| metadata.is_file() && metadata.len() > 0)
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::time::Duration;

    use nominal_api::tonic::io::nominal::scout::api::proto::DoublePoint;
    use nominal_api::tonic::io::nominal::scout::api::proto::WriteRequestNominal;
    use parking_lot::Mutex;

    use super::*;
    use crate::consumer::AvroFileConsumer;
    use crate::consumer::ConsumerError;
    use crate::consumer::ConsumerResult;
    use crate::consumer::RequestConsumerWithFallback;
    use crate::consumer::WriteRequestConsumer;
    use crate::stream::NominalDatasetStream;
    use crate::stream::NominalDatasetStreamBuilder;
    use crate::stream::NominalStreamOpts;
    use crate::stream::StreamBuildError;
    use crate::types::ChannelDescriptor;

    const DATASET_RID: &str = "ri.catalog.main.dataset.close-test";

    #[derive(Debug)]
    struct FailingConsumer;

    impl WriteRequestConsumer for FailingConsumer {
        fn consume(&self, _request: &WriteRequestNominal) -> ConsumerResult<()> {
            Err(ConsumerError::RequestError("timed out".into()))
        }
    }

    #[derive(Debug)]
    struct SucceedingConsumer;

    impl WriteRequestConsumer for SucceedingConsumer {
        fn consume(&self, _request: &WriteRequestNominal) -> ConsumerResult<()> {
            Ok(())
        }
    }

    /// Records each call, and the number of points each file held at that moment.
    #[derive(Debug, Default)]
    struct RecordingHandler {
        calls: Mutex<Vec<Vec<(StreamFile, usize)>>>,
    }

    impl CloseHandler for Arc<RecordingHandler> {
        fn on_close(&self, files: &[StreamFile]) -> Result<(), CloseError> {
            let seen = files
                .iter()
                .map(|file| (file.clone(), avro_point_count(&file.path)))
                .collect();
            self.calls.lock().push(seen);
            Ok(())
        }
    }

    fn avro_point_count(path: &Path) -> usize {
        let reader = apache_avro::Reader::new(std::fs::File::open(path).unwrap()).unwrap();
        reader
            .map(|record| {
                let apache_avro::types::Value::Record(fields) = record.unwrap() else {
                    panic!("expected a record");
                };
                fields
                    .into_iter()
                    .find_map(|(name, value)| match (name.as_str(), value) {
                        ("timestamps", apache_avro::types::Value::Array(values)) => {
                            Some(values.len())
                        }
                        _ => None,
                    })
                    .unwrap()
            })
            .sum()
    }

    fn opts() -> NominalStreamOpts {
        NominalStreamOpts::default()
            .with_max_points_per_record(10)
            .with_max_request_delay(Duration::from_millis(10))
    }

    fn enqueue_points(stream: &NominalDatasetStream, count: usize) {
        let points = (0..count)
            .map(|i| DoublePoint {
                timestamp: Some(crate::types::IntoTimestamp::into_timestamp(i as i64)),
                value: i as f64,
            })
            .collect::<Vec<_>>();
        stream.enqueue(&ChannelDescriptor::new("value"), points);
    }

    fn stream_with_fallback<P: WriteRequestConsumer + 'static>(
        primary: P,
        path: &Path,
        handler: Arc<dyn CloseHandler>,
    ) -> NominalDatasetStream {
        let rid = ResourceIdentifier::new(DATASET_RID).unwrap();
        let fallback = AvroFileConsumer::new_lazy(path, Some(rid.clone())).unwrap();
        NominalDatasetStream::new_with_consumer(
            RequestConsumerWithFallback::new(primary, fallback),
            opts(),
        )
        .with_close_action(CloseAction {
            files: vec![StreamFile::new(
                path,
                StreamFileKind::FailedRequests,
                Some(rid),
            )],
            handler,
        })
    }

    #[test]
    fn handler_receives_the_complete_fallback_file_after_failures() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fallback.avro");
        let handler = Arc::new(RecordingHandler::default());

        let stream = stream_with_fallback(FailingConsumer, &path, Arc::new(handler.clone()));
        for _ in 0..5 {
            enqueue_points(&stream, 10);
        }
        drop(stream);

        let calls = handler.calls.lock();
        assert_eq!(calls.len(), 1, "the handler runs once");
        let [(file, points)] = calls[0].as_slice() else {
            panic!("expected one file, got {:?}", calls[0]);
        };
        assert_eq!(file.path, path);
        assert_eq!(file.kind, StreamFileKind::FailedRequests);
        assert_eq!(
            file.dataset_rid,
            Some(ResourceIdentifier::new(DATASET_RID).unwrap())
        );
        assert_eq!(*points, 50);
    }

    #[test]
    fn handler_receives_no_files_when_every_request_succeeds() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fallback.avro");
        let handler = Arc::new(RecordingHandler::default());

        let stream = stream_with_fallback(SucceedingConsumer, &path, Arc::new(handler.clone()));
        enqueue_points(&stream, 10);
        drop(stream);

        assert_eq!(*handler.calls.lock(), vec![Vec::new()]);
        assert!(!path.exists());
    }

    #[derive(Debug)]
    struct BlockingHandler {
        handle: tokio::runtime::Handle,
        ran: Arc<Mutex<bool>>,
    }

    impl CloseHandler for BlockingHandler {
        fn on_close(&self, _files: &[StreamFile]) -> Result<(), CloseError> {
            self.handle
                .block_on(async { tokio::time::sleep(Duration::from_millis(1)).await });
            *self.ran.lock() = true;
            Ok(())
        }
    }

    #[test]
    fn handler_can_block_on_the_runtime_when_dropped_from_async_code() {
        let runtime = tokio::runtime::Builder::new_multi_thread()
            .worker_threads(2)
            .enable_all()
            .build()
            .unwrap();
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fallback.avro");
        let ran = Arc::new(Mutex::new(false));
        let handler = BlockingHandler {
            handle: runtime.handle().clone(),
            ran: ran.clone(),
        };

        let stream = stream_with_fallback(FailingConsumer, &path, Arc::new(handler));
        enqueue_points(&stream, 10);
        runtime.block_on(async move { drop(stream) });

        assert!(*ran.lock());
    }

    #[derive(Debug)]
    struct FailingHandler;

    impl CloseHandler for FailingHandler {
        fn on_close(&self, _files: &[StreamFile]) -> Result<(), CloseError> {
            Err("upload failed".into())
        }
    }

    #[test]
    fn a_failing_handler_leaves_the_file_in_place() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("fallback.avro");

        let stream = stream_with_fallback(FailingConsumer, &path, Arc::new(FailingHandler));
        enqueue_points(&stream, 10);
        drop(stream);

        assert_eq!(avro_point_count(&path), 10);
    }

    #[test]
    fn upload_on_close_without_files_sends_nothing() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        // Nothing listens on port 9; any request would fail.
        let clients = NominalApiClients::from_uri("http://127.0.0.1:9/api");
        let handler = UploadOnClose::new(
            clients,
            runtime.handle().clone(),
            BearerToken::new("token").unwrap(),
            UploadOnCloseOpts::default(),
        );

        handler.on_close(&[]).unwrap();
    }

    fn build_error(builder: NominalDatasetStreamBuilder) -> StreamBuildError {
        match builder.try_build() {
            Ok(_) => panic!("expected a build error"),
            Err(e) => e,
        }
    }

    #[test]
    fn upload_on_close_requires_a_file_fallback() {
        let runtime = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        let builder = NominalDatasetStreamBuilder::new()
            .stream_to_core(
                BearerToken::new("token").unwrap(),
                ResourceIdentifier::new(DATASET_RID).unwrap(),
                runtime.handle().clone(),
            )
            .upload_on_close(UploadOnCloseOpts::default());

        assert!(
            matches!(build_error(builder), StreamBuildError::Invalid(message) if message.contains("with_file_fallback"))
        );
    }

    #[test]
    fn upload_on_close_requires_streaming_to_core() {
        let dir = tempfile::tempdir().unwrap();
        let builder = NominalDatasetStreamBuilder::new()
            .stream_to_file(dir.path().join("out.avro"))
            .with_file_fallback(dir.path().join("fallback.avro"))
            .upload_on_close(UploadOnCloseOpts::default());

        assert!(
            matches!(build_error(builder), StreamBuildError::Invalid(message) if message.contains("stream_to_core"))
        );
    }

    #[test]
    fn builder_runs_the_on_close_handler() {
        let dir = tempfile::tempdir().unwrap();
        let handler = Arc::new(RecordingHandler::default());
        let stream = NominalDatasetStreamBuilder::new()
            .stream_to_file(dir.path().join("out.avro"))
            .with_file_fallback(dir.path().join("fallback.avro"))
            .on_close(handler.clone())
            .with_options(opts())
            .build();
        enqueue_points(&stream, 10);
        drop(stream);

        // The file stream never fails, so the fallback file is never created.
        assert_eq!(*handler.calls.lock(), vec![Vec::new()]);
    }
}
