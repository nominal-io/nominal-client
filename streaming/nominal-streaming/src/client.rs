use std::fmt;
use std::fmt::Debug;
use std::fmt::Write as _;
use std::future::Future;
use std::sync::Arc;
use std::sync::LazyLock;
use std::time::Duration;

use conjure_error::Error;
use conjure_http::client::AsyncClient;
use conjure_http::client::AsyncRequestBody;
use conjure_http::client::AsyncService;
use conjure_http::client::ConjureRuntime;
use conjure_http::private::header::HeaderName;
use conjure_http::private::header::HeaderValue;
use conjure_http::private::header::CONTENT_ENCODING;
use conjure_http::private::header::CONTENT_TYPE;
use conjure_http::private::Request;
use conjure_http::private::Response;
use conjure_object::BearerToken;
use conjure_object::ResourceIdentifier;
use conjure_runtime::Agent;
use conjure_runtime::BodyWriter;
use conjure_runtime::Client;
use conjure_runtime::Idempotency;
use conjure_runtime::ResponseBody;
use conjure_runtime::UserAgent;
use nominal_api::clients::ingest::api::AsyncIngestServiceClient;
use nominal_api::clients::upload::api::AsyncUploadServiceClient;
use nominal_api::objects::api::rids::NominalDataSourceOrDatasetRid;
use nominal_api::objects::api::rids::WorkspaceRid;
use url::Url;

use crate::ai_agent::ai_agent_header_value;
use crate::ai_agent::AI_AGENT_HEADER;
use crate::types::AuthProvider;

pub mod conjure {
    pub use conjure_error as error;
    pub use conjure_http as http;
    pub use conjure_object as object;
    pub use conjure_runtime as runtime;
}

/// The URL that points toward's Nominal's default production deployment.
pub const PRODUCTION_API_URL: &str = "https://api.gov.nominal.io/api";

const USER_AGENT: &str = "nominal-streaming";

/// Default overall deadline for HTTP attempts and retry sleeps.
pub const DEFAULT_DELIVERY_TIMEOUT: Duration = Duration::from_secs(60);

/// HTTP attempt and retry settings for Core uploads.
///
/// Conjure owns retries, including jitter and Retry-After. The pinned runtime retries
/// 429, 503, and (for these idempotent requests) 500 and transport errors. It does not
/// retry 502 or 504. Retries replay the same encoded body and may duplicate delivery.
/// Configure the overall deadline separately with `NominalStreamOpts::with_delivery_timeout`
/// or `NominalApiClients::send_with_timeout`.
#[derive(Debug, Clone)]
#[non_exhaustive]
pub struct TransportOptions {
    /// Additional attempts after the initial request (0 disables retries; maximum 31).
    pub max_retries: u32,
    pub backoff_slot: Duration,
    pub connect_timeout: Duration,
    pub read_timeout: Duration,
    pub write_timeout: Duration,
}

impl Default for TransportOptions {
    fn default() -> Self {
        Self {
            max_retries: 5,
            backoff_slot: Duration::from_millis(250),
            connect_timeout: Duration::from_secs(5),
            read_timeout: Duration::from_secs(15),
            write_timeout: Duration::from_secs(15),
        }
    }
}

impl TransportOptions {
    /// Check positive durations and the runtime's exponential-backoff arithmetic limits.
    pub fn validate(&self) -> Result<(), &'static str> {
        if self.max_retries > 31 {
            return Err("max_retries must be at most 31");
        }
        if [
            self.backoff_slot,
            self.connect_timeout,
            self.read_timeout,
            self.write_timeout,
        ]
        .iter()
        .any(Duration::is_zero)
        {
            return Err("transport durations must be greater than zero");
        }
        let scale = 1_u32 << self.max_retries.saturating_sub(1);
        if self.backoff_slot.checked_mul(scale).is_none() {
            return Err("retry backoff exceeds duration range");
        }
        Ok(())
    }
}

/// The program name and version at the start of the `User-Agent` header of requests to Nominal.
///
/// Nominal's usage reporting groups requests by this agent. The default is
/// `nominal-streaming/<crate version>`. For any other agent, the header starts with
/// `<name>/<version> nominal-streaming/<crate version>`. The HTTP client appends its own agents
/// after these.
///
/// Set it with [`NominalStreamOpts::with_user_agent`](crate::stream::NominalStreamOpts::with_user_agent),
/// [`NominalLogStreamOpts::user_agent`](crate::log::NominalLogStreamOpts::user_agent) or
/// [`NominalApiClients::try_from_url`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProductAgent(Agent);

#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum ProductAgentError {
    #[error(
        "invalid user agent name {0:?}: must start with an ASCII letter and contain only ASCII \
         letters, digits and hyphens"
    )]
    InvalidName(String),
    #[error(
        "invalid user agent version {0:?}: must be dot-separated numbers, optionally followed by \
         `-rcN` and a `git describe` suffix such as `-5-gabc123`"
    )]
    InvalidVersion(String),
}

impl ProductAgent {
    /// Returns an error for a name or version the HTTP client does not accept.
    ///
    /// - A name starts with an ASCII letter and contains only ASCII letters, digits and hyphens,
    ///   such as `nominal-matlab`.
    /// - A version is dot-separated numbers, optionally followed by `-rcN` and a `git describe`
    ///   suffix, such as `0.3.0`, `0.3.0-rc1` or `0.3.0-5-gabc123`.
    pub fn new(name: &str, version: &str) -> Result<Self, ProductAgentError> {
        let valid_name = name.starts_with(|c: char| c.is_ascii_alphabetic())
            && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '-');
        if !valid_name {
            return Err(ProductAgentError::InvalidName(name.to_string()));
        }
        // The HTTP client panics on a name it rejects and replaces a version it rejects.
        let agent = Agent::new(name, version);
        if agent.version() != version {
            return Err(ProductAgentError::InvalidVersion(version.to_string()));
        }
        Ok(Self(agent))
    }

    pub fn name(&self) -> &str {
        self.0.name()
    }

    pub fn version(&self) -> &str {
        self.0.version()
    }
}

impl fmt::Display for ProductAgent {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        fmt::Display::fmt(&self.0, f)
    }
}

impl Default for ProductAgent {
    fn default() -> Self {
        Self(Agent::new(USER_AGENT, env!("CARGO_PKG_VERSION")))
    }
}

/// The agent as the HTTP client's type, for clients built outside this crate that should send the
/// same name and version.
impl From<ProductAgent> for Agent {
    fn from(product: ProductAgent) -> Self {
        product.0
    }
}

impl From<&ProductAgent> for Agent {
    fn from(product: &ProductAgent) -> Self {
        product.0.clone()
    }
}

fn user_agent(product: &ProductAgent) -> UserAgent {
    let mut user_agent = UserAgent::new(product.into());
    let streaming = ProductAgent::default();
    if *product != streaming {
        user_agent.push_agent(streaming.into());
    }
    user_agent
}

/// A Conjure client that adds the [`AI_AGENT_HEADER`] header to every request.
#[derive(Clone)]
pub struct ConjureClient {
    inner: Client,
    ai_agent: HeaderValue,
}

impl ConjureClient {
    pub fn new(inner: Client) -> Self {
        Self {
            inner,
            ai_agent: ai_agent_header_value(),
        }
    }
}

impl AsyncClient for ConjureClient {
    type BodyWriter = BodyWriter;
    type ResponseBody = ResponseBody;

    fn send(
        &self,
        mut request: Request<AsyncRequestBody<'_, Self::BodyWriter>>,
    ) -> impl Future<Output = Result<Response<Self::ResponseBody>, Error>> + Send {
        insert_ai_agent(&mut request, &self.ai_agent);
        self.inner.send(request)
    }
}

fn insert_ai_agent<B>(request: &mut Request<B>, ai_agent: &HeaderValue) {
    request
        .headers_mut()
        .insert(HeaderName::from_static(AI_AGENT_HEADER), ai_agent.clone());
}

impl AuthProvider for BearerToken {
    fn token(&self) -> Option<BearerToken> {
        Some(self.clone())
    }
}

#[derive(Debug, Clone)]
pub struct TokenAndWorkspaceRid {
    pub token: BearerToken,
    pub workspace_rid: Option<WorkspaceRid>,
}

impl AuthProvider for TokenAndWorkspaceRid {
    fn token(&self) -> Option<BearerToken> {
        Some(self.token.clone())
    }

    fn workspace_rid(&self) -> Option<WorkspaceRid> {
        self.workspace_rid.clone()
    }
}

#[derive(Clone)]
pub struct NominalApiClients {
    /// Writes through [`Self::send`] add the [`AI_AGENT_HEADER`] header; direct calls don't.
    pub streaming: Client,
    pub upload: AsyncUploadServiceClient<ConjureClient>,
    pub ingest: AsyncIngestServiceClient<ConjureClient>,
    ai_agent: HeaderValue,
}

impl Debug for NominalApiClients {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NominalApiClients")
            .field("streaming", &"Client")
            .field("upload", &"UploadServiceAsyncClient<ConjureClient>")
            .field("ingest", &"IngestServiceAsyncClient<ConjureClient>")
            .finish()
    }
}

impl NominalApiClients {
    pub fn from_uri(base_uri: &str) -> Self {
        Self::from_uri_with_options(base_uri, &TransportOptions::default())
    }

    /// Configure the streaming HTTP client. Set the send deadline separately with
    /// [`Self::send_with_timeout`]; [`Self::send`] uses the default 60-second deadline.
    pub fn from_uri_with_options(base_uri: &str, options: &TransportOptions) -> Self {
        Self::try_from_uri_with_options(base_uri, options).expect("Failed to create API clients")
    }

    /// Fallible variant of [`Self::from_uri_with_options`].
    pub fn try_from_uri_with_options(
        base_uri: &str,
        options: &TransportOptions,
    ) -> Result<Self, Error> {
        let base_uri = base_uri.parse::<url::Url>().map_err(Error::internal_safe)?;
        Self::try_from_url_with_options(base_uri, &ProductAgent::default(), options)
    }

    pub fn try_from_url(base_url: Url, agent: &ProductAgent) -> Result<Self, Error> {
        Self::try_from_url_with_options(base_url, agent, &TransportOptions::default())
    }

    pub(crate) fn try_from_url_with_options(
        base_url: Url,
        agent: &ProductAgent,
        options: &TransportOptions,
    ) -> Result<Self, Error> {
        let streaming = streaming_client(base_url.clone(), agent, options)?;
        let services = async_conjure_client("upload-ingest", base_url, agent)?;
        Ok(Self::from_conjure_clients(
            streaming,
            services,
            &Arc::new(ConjureRuntime::default()),
        ))
    }

    /// NOTE: the conjure client type is a shared handle, and cheap to clone.
    pub fn from_conjure_clients(
        streaming: Client,
        services: Client,
        runtime: &Arc<ConjureRuntime>,
    ) -> Self {
        let services = ConjureClient::new(services);
        Self {
            streaming,
            upload: AsyncUploadServiceClient::new(services.clone(), runtime),
            ingest: AsyncIngestServiceClient::new(services, runtime),
            ai_agent: ai_agent_header_value(),
        }
    }

    pub async fn send(&self, req: WriteRequest<'_>) -> Result<Response<ResponseBody>, Error> {
        self.send_with_timeout(req, DEFAULT_DELIVERY_TIMEOUT).await
    }

    /// Bound all attempts and retry sleeps. A timeout has an unknown delivery outcome.
    pub async fn send_with_timeout(
        &self,
        mut req: WriteRequest<'_>,
        timeout: Duration,
    ) -> Result<Response<ResponseBody>, Error> {
        insert_ai_agent(&mut req, &self.ai_agent);
        let endpoint = req
            .extensions()
            .get::<conjure_http::client::Endpoint>()
            .map(|endpoint| endpoint.name())
            .unwrap_or("unknown");
        let started = std::time::Instant::now();
        let result = tokio::time::timeout(timeout, self.streaming.send(req)).await;
        let deadline_expired = result.is_err();
        let result = result
            .map_err(Error::internal_safe)
            .and_then(|result| result);
        tracing::debug!(
            endpoint,
            elapsed_micros = started.elapsed().as_micros() as u64,
            deadline_expired,
            delivery_timeout_ms = timeout.as_millis() as u64,
            success = result.is_ok(),
            status = result
                .as_ref()
                .ok()
                .map(|response| response.status().as_u16()),
            error = result.as_ref().err().map(describe_request_error),
            "Core upload completed"
        );
        result
    }
}

/// Compact, single-line summary of a failed request: the conjure error kind, the
/// HTTP status when the failure came from a response, and the cause chain's
/// Display output.
///
/// Deliberately NOT the conjure `Error`'s Debug form, which embeds captured
/// backtraces and parameter maps — several KB per line in the per-request warn
/// logs that high-volume callers (e.g. Lambda ingest) run with.
pub(crate) fn describe_request_error(e: &conjure_error::Error) -> String {
    let mut out = match e.kind() {
        conjure_error::ErrorKind::Service(s) => format!("service error {}", s.error_code()),
        conjure_error::ErrorKind::Throttle(_) => "throttled (429)".to_owned(),
        conjure_error::ErrorKind::Unavailable(_) => "unavailable (503)".to_owned(),
        _ => "unknown error kind".to_owned(),
    };
    let mut cause: Option<&(dyn std::error::Error + 'static)> = Some(e.cause());
    while let Some(c) = cause {
        if let Some(remote) = c.downcast_ref::<conjure::runtime::errors::RemoteError>() {
            let _ = write!(out, ": {c} (http {})", remote.status());
        } else {
            let _ = write!(out, ": {c}");
        }
        cause = c.source();
    }
    out
}

pub static PRODUCTION_CLIENTS: LazyLock<NominalApiClients> =
    LazyLock::new(|| NominalApiClients::from_uri(PRODUCTION_API_URL));

pub fn async_conjure_streaming_client(uri: Url, agent: &ProductAgent) -> Result<Client, Error> {
    streaming_client(uri, agent, &TransportOptions::default())
}

pub fn async_conjure_streaming_client_with_options(
    uri: Url,
    options: &TransportOptions,
) -> Result<Client, Error> {
    streaming_client(uri, &ProductAgent::default(), options)
}

fn streaming_client(
    uri: Url,
    agent: &ProductAgent,
    options: &TransportOptions,
) -> Result<Client, Error> {
    options.validate().map_err(|message| {
        Error::internal_safe(std::io::Error::new(
            std::io::ErrorKind::InvalidInput,
            message,
        ))
    })?;
    Client::builder()
        .service("core-streaming-rs")
        .user_agent(user_agent(agent))
        .uri(uri)
        .connect_timeout(options.connect_timeout)
        .read_timeout(options.read_timeout)
        .write_timeout(options.write_timeout)
        .backoff_slot_size(options.backoff_slot)
        .max_num_retries(options.max_retries)
        // enables retries for POST endpoints like the streaming ingest one
        .idempotency(Idempotency::Always)
        .build()
}

pub fn async_conjure_client(
    service: &'static str,
    uri: Url,
    agent: &ProductAgent,
) -> Result<Client, Error> {
    Client::builder()
        .service(service)
        .user_agent(user_agent(agent))
        .uri(uri)
        .build()
}

pub type WriteRequest<'a> = Request<AsyncRequestBody<'a, BodyWriter>>;

/// Zstd compression level for request bodies.
///
/// Level 1 compresses at speeds comparable to snappy while producing a substantially smaller body
/// (snappy has no entropy coder), and every byte saved feeds straight into per-request upload
/// time. Higher levels shrink telemetry payloads little further and cost disproportionate CPU.
const ZSTD_LEVEL: i32 = 1;

pub fn encode_request(
    write_request_bytes: &[u8],
    api_key: &BearerToken,
    data_source_rid: &ResourceIdentifier,
) -> std::io::Result<WriteRequest<'static>> {
    let mut request = compressed_protobuf_request(compress(write_request_bytes)?, api_key);
    let mut path = conjure_http::private::UriBuilder::new();
    path.push_literal("/storage/writer/v1/nominal");

    let nominal_data_source_or_dataset_rid = NominalDataSourceOrDatasetRid(data_source_rid.clone());
    path.push_path_parameter(&nominal_data_source_or_dataset_rid);

    *request.uri_mut() = path.build();
    request
        .extensions_mut()
        .insert(conjure_http::client::Endpoint::new(
            "NominalChannelWriterService",
            None,
            "writeNominalBatches",
            "/storage/writer/v1/nominal/{dataSourceRid}",
        ));
    Ok(request)
}

const COLUMNAR_PATH: &str = "/storage/writer/v1/nominal-columnar";

pub(crate) fn columnar_request(body: bytes::Bytes, api_key: &BearerToken) -> WriteRequest<'static> {
    let mut request = compressed_protobuf_request(body, api_key);
    *request.uri_mut() = COLUMNAR_PATH.parse().unwrap();
    request
        .extensions_mut()
        .insert(conjure_http::client::Endpoint::new(
            "NominalChannelWriterService",
            None,
            "writeNominalColumnarBatches",
            COLUMNAR_PATH,
        ));
    request
}

#[cfg(test)]
mod transport_tests {
    use std::time::Duration;

    use tokio::io::AsyncReadExt;
    use tokio::io::AsyncWriteExt;

    use super::*;

    async fn scripted_server(
        statuses: Vec<u16>,
        retry_after: Option<u64>,
    ) -> (
        Url,
        tokio::task::JoinHandle<Vec<Vec<u8>>>,
        Arc<std::sync::atomic::AtomicUsize>,
    ) {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap())
            .parse()
            .unwrap();
        let attempts = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let counter = attempts.clone();
        let task = tokio::spawn(async move {
            let mut bodies = Vec::new();
            for status in statuses {
                let (mut socket, _) = listener.accept().await.unwrap();
                let mut bytes = Vec::new();
                let header_end = loop {
                    let byte = socket.read_u8().await.unwrap();
                    bytes.push(byte);
                    if bytes.ends_with(b"\r\n\r\n") {
                        break bytes.len();
                    }
                };
                let headers = String::from_utf8_lossy(&bytes);
                let length: usize = headers
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse().unwrap())
                    })
                    .unwrap();
                let mut body = vec![0; length];
                socket.read_exact(&mut body).await.unwrap();
                assert_eq!(header_end, bytes.len());
                bodies.push(body);
                counter.fetch_add(1, std::sync::atomic::Ordering::SeqCst);
                let extra = retry_after
                    .map(|secs| format!("Retry-After: {secs}\r\n"))
                    .unwrap_or_default();
                socket.write_all(format!("HTTP/1.1 {status} Test\r\nContent-Length: 0\r\nConnection: close\r\n{extra}\r\n").as_bytes()).await.unwrap();
            }
            bodies
        });
        (url, task, attempts)
    }

    fn request() -> WriteRequest<'static> {
        encode_request(
            b"one immutable payload",
            &"test-token".parse().unwrap(),
            &"ri.catalog.main.dataset.test".parse().unwrap(),
        )
        .unwrap()
    }

    #[tokio::test]
    async fn defaults_allow_five_additional_attempts() {
        for status in [429, 500, 503] {
            let (url, server, _) =
                scripted_server(vec![status, status, status, status, status, 204], None).await;
            let clients = NominalApiClients::from_uri(url.as_str());
            clients.send(request()).await.unwrap();
            let bodies = server.await.unwrap();
            assert_eq!(bodies.len(), 6);
            assert!(bodies.windows(2).all(|pair| pair[0] == pair[1]));
        }
    }

    #[tokio::test]
    async fn retries_classified_statuses_with_identical_bytes() {
        for status in [429, 500, 503] {
            let (url, server, _) = scripted_server(vec![status, status, 204], None).await;
            let options = TransportOptions {
                backoff_slot: Duration::from_millis(1),
                ..Default::default()
            };
            let clients = NominalApiClients::from_uri_with_options(url.as_str(), &options);
            clients.send(request()).await.unwrap();
            let bodies = server.await.unwrap();
            assert_eq!(bodies.len(), 3);
            assert!(bodies.windows(2).all(|pair| pair[0] == pair[1]));
        }
    }

    #[tokio::test]
    async fn does_not_retry_unclassified_statuses() {
        for status in [400, 401, 403, 502, 504] {
            let (url, server, _) = scripted_server(vec![status, 204], None).await;
            let clients = NominalApiClients::from_uri(url.as_str());
            assert!(clients.send(request()).await.is_err());
            server.abort();
        }
    }

    #[tokio::test]
    async fn deadline_bounds_retry_after_sleep() {
        let (url, server, _) = scripted_server(vec![429], Some(3600)).await;
        let clients = NominalApiClients::from_uri(url.as_str());
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            clients.send_with_timeout(request(), Duration::from_millis(100)),
        )
        .await
        .unwrap();
        assert!(result.is_err());
        assert_eq!(server.await.unwrap().len(), 1);
    }

    #[tokio::test]
    async fn deadline_bounds_a_stalled_attempt() {
        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
        let url = format!("http://{}", listener.local_addr().unwrap());
        let server = tokio::spawn(async move {
            let (_socket, _) = listener.accept().await.unwrap();
            std::future::pending::<()>().await;
        });
        let clients = NominalApiClients::from_uri(&url);
        let result = tokio::time::timeout(
            Duration::from_secs(2),
            clients.send_with_timeout(request(), Duration::from_millis(100)),
        )
        .await
        .unwrap();
        assert!(result.is_err());
        server.abort();
    }

    #[rstest::rstest]
    #[case::exhausted_retries(false)]
    #[case::delivery_deadline(true)]
    fn exhausted_upload_reaches_existing_avro_fallback(#[case] deadline: bool) {
        use apache_avro::types::Value;

        use crate::stream::NominalDatasetStreamBuilder;
        use crate::stream::NominalStreamOpts;
        use crate::types::ChannelDescriptor;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let statuses = if deadline {
            vec![429]
        } else {
            vec![503, 503, 503]
        };
        let expected_attempts = statuses.len();
        let (url, server, _) =
            runtime.block_on(scripted_server(statuses, deadline.then_some(3600)));
        let directory = tempfile::tempdir().unwrap();
        let path = directory.path().join("fallback.avro");
        let options = TransportOptions {
            max_retries: 2,
            backoff_slot: Duration::from_millis(1),
            ..Default::default()
        };
        let started = std::time::Instant::now();
        {
            let stream = NominalDatasetStreamBuilder::new()
                .stream_to_core(
                    "test-token".parse().unwrap(),
                    "ri.catalog.main.dataset.test".parse().unwrap(),
                    runtime.handle().clone(),
                )
                .with_file_fallback(&path)
                .with_options(
                    NominalStreamOpts::default()
                        .with_base_api_url(url.as_str())
                        .with_transport_options(options)
                        .with_delivery_timeout(if deadline {
                            Duration::from_millis(100)
                        } else {
                            DEFAULT_DELIVERY_TIMEOUT
                        }),
                )
                .build();
            let mut writer = stream.double_writer(ChannelDescriptor::new("temperature"));
            writer.push(123_i64, 42.5);
        }
        if deadline {
            assert!(
                started.elapsed() < Duration::from_secs(2),
                "configured delivery deadline was not applied"
            );
        }
        let bodies = runtime.block_on(server).unwrap();
        assert_eq!(bodies.len(), expected_attempts);
        assert!(bodies.windows(2).all(|pair| pair[0] == pair[1]));
        // The lazy fallback appends the start time to the configured file name.
        let mut files = std::fs::read_dir(directory.path()).unwrap();
        let fallback = files.next().unwrap().unwrap().path();
        assert!(files.next().is_none());
        let records = apache_avro::Reader::new(std::fs::File::open(fallback).unwrap())
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        assert_eq!(records.len(), 1);
        let Value::Record(fields) = &records[0] else {
            panic!("expected record")
        };
        assert!(fields.contains(&("channel".into(), Value::String("temperature".into()))));
        assert!(fields.contains(&("timestamps".into(), Value::Array(vec![Value::Long(123)]))));
        assert!(fields.contains(&(
            "values".into(),
            Value::Array(vec![Value::Union(0, Box::new(Value::Double(42.5)))])
        )));
    }

    #[rstest::rstest]
    #[case::acknowledged(vec![503, 204], None, true)]
    #[case::exhausted_retries(vec![503, 503, 503], None, false)]
    #[case::delivery_deadline(vec![429], Some(3600), false)]
    #[case::bad_gateway(vec![502], None, false)]
    #[case::gateway_timeout(vec![504], None, false)]
    fn log_delivery_preserves_only_unconfirmed_records(
        #[case] statuses: Vec<u16>,
        #[case] retry_after: Option<u64>,
        #[case] acknowledged: bool,
    ) {
        use crate::log::LogRecord;
        use crate::log::NominalLogStream;
        use crate::log::NominalLogStreamOpts;
        let runtime = tokio::runtime::Runtime::new().unwrap();
        let expected_attempts = statuses.len();
        let (url, server, attempts) = runtime.block_on(scripted_server(statuses, retry_after));
        let directory = tempfile::tempdir().unwrap();
        let options = NominalLogStreamOpts {
            base_api_url: url.to_string(),
            transport: TransportOptions {
                max_retries: 2,
                backoff_slot: Duration::from_millis(1),
                ..Default::default()
            },
            delivery_timeout: Duration::from_millis(500),
            ..Default::default()
        };
        let stream = NominalLogStream::builder()
            .stream_to_core(
                "test-token".parse::<BearerToken>().unwrap(),
                "ri.catalog.main.dataset.test".parse().unwrap(),
                runtime.handle().clone(),
            )
            .with_file_fallback(directory.path())
            .with_options(options)
            .build()
            .unwrap();
        stream
            .enqueue(
                "application",
                LogRecord::new(123, "hello", [("service".into(), "test".into())].into()),
            )
            .unwrap();
        let started = std::time::Instant::now();
        let stats = stream.close().unwrap();
        assert!(started.elapsed() < Duration::from_secs(2));
        assert_eq!(stats.requests, 1);
        assert_eq!(stats.failed_records, 0);
        assert_eq!(stats.acknowledged_records, u64::from(acknowledged));
        assert_eq!(stats.backed_up_records, u64::from(!acknowledged));
        assert_eq!(
            attempts.load(std::sync::atomic::Ordering::SeqCst),
            expected_attempts
        );
        let bodies = runtime.block_on(server).unwrap();
        assert!(bodies.windows(2).all(|pair| pair[0] == pair[1]));
        let files = std::fs::read_dir(directory.path())
            .unwrap()
            .map(|f| f.unwrap().path())
            .collect::<Vec<_>>();
        if acknowledged {
            assert!(files.is_empty());
        } else {
            assert_eq!(files.len(), 2, "one journal segment and one manifest");
            let journal = files
                .iter()
                .find(|p| p.extension().is_some_and(|e| e == "jsonl"))
                .unwrap();
            let row: serde_json::Value =
                serde_json::from_str(&std::fs::read_to_string(journal).unwrap()).unwrap();
            assert_eq!(
                row,
                serde_json::json!({"MESSAGE":"hello", "__REALTIME_TIMESTAMP":"123", "service":"test"})
            );
        }
    }

    #[tokio::test]
    async fn retry_budget_is_additional_attempts() {
        for max_retries in [0, 2] {
            let mut statuses = vec![500; max_retries as usize + 1];
            // An extra attempt would succeed, exposing an off-by-one retry budget.
            statuses.push(204);
            let (url, server, attempts) = scripted_server(statuses, None).await;
            let options = TransportOptions {
                max_retries,
                backoff_slot: Duration::from_millis(1),
                ..Default::default()
            };
            let clients = NominalApiClients::from_uri_with_options(url.as_str(), &options);
            assert!(clients.send(request()).await.is_err());
            assert_eq!(
                attempts.load(std::sync::atomic::Ordering::SeqCst),
                max_retries as usize + 1
            );
            server.abort();
        }
    }
}

#[cfg(test)]
mod options_tests {
    use super::*;

    #[test]
    fn validates_retry_arithmetic_and_positive_durations() {
        let mut options = TransportOptions::default();
        assert!(options.validate().is_ok());
        options.max_retries = 32;
        assert!(options.validate().is_err());
        options.max_retries = 31;
        assert!(options.validate().is_ok());
        options.backoff_slot = Duration::MAX;
        assert!(options.validate().is_err());
        options = TransportOptions::default();
        options.connect_timeout = Duration::ZERO;
        assert!(options.validate().is_err());
        options = TransportOptions::default();
        options.max_retries = 0;
        assert!(options.validate().is_ok());
    }

    #[test]
    fn fallible_constructor_rejects_invalid_url() {
        assert!(NominalApiClients::try_from_uri_with_options(
            "invalid",
            &TransportOptions::default()
        )
        .is_err());
    }
}

/// Compress once into a fixed body that Conjure can replay without re-encoding.
pub(crate) fn compress(bytes: &[u8]) -> std::io::Result<bytes::Bytes> {
    zstd::bulk::compress(bytes, ZSTD_LEVEL).map(Into::into)
}

pub(crate) fn compressed_protobuf_request(
    body: bytes::Bytes,
    api_key: &BearerToken,
) -> WriteRequest<'static> {
    let mut request = Request::new(AsyncRequestBody::Fixed(body));
    let headers = request.headers_mut();
    headers.insert(CONTENT_TYPE, "application/x-protobuf".parse().unwrap());
    headers.insert(CONTENT_ENCODING, "zstd".parse().unwrap());
    *request.method_mut() = conjure_http::private::http::Method::POST;
    conjure_http::private::encode_header_auth(&mut request, api_key);
    request
}

#[cfg(test)]
mod tests {
    use super::*;

    const CRATE_AGENT: &str = concat!("nominal-streaming/", env!("CARGO_PKG_VERSION"));

    #[test]
    fn user_agent_is_crate_agent_by_default() {
        assert_eq!(ProductAgent::default().to_string(), CRATE_AGENT);
        assert_eq!(
            user_agent(&ProductAgent::default()).to_string(),
            CRATE_AGENT
        );
    }

    #[test]
    fn user_agent_puts_product_agent_before_crate_agent() {
        let agent = ProductAgent::new("nominal-matlab", "0.3.0").unwrap();
        assert_eq!(
            user_agent(&agent).to_string(),
            format!("nominal-matlab/0.3.0 {CRATE_AGENT}")
        );
    }

    #[test]
    fn insert_ai_agent_sets_the_header_once() {
        let mut request = Request::new(());
        request
            .headers_mut()
            .insert(AI_AGENT_HEADER, HeaderValue::from_static("stale"));
        insert_ai_agent(&mut request, &HeaderValue::from_static("codex"));
        let values: Vec<_> = request.headers().get_all(AI_AGENT_HEADER).iter().collect();
        assert_eq!(values, [HeaderValue::from_static("codex")]);
    }

    #[test]
    fn product_agent_converts_into_http_client_agent() {
        let product = ProductAgent::new("nominal-matlab", "0.3.0-rc1").unwrap();
        let expected = Agent::new("nominal-matlab", "0.3.0-rc1");
        assert_eq!(Agent::from(&product), expected);
        assert_eq!(Agent::from(product), expected);
    }

    #[rstest::rstest]
    #[case("nominal-matlab", "0.3.0")]
    #[case("NominalLabVIEW", "1")]
    #[case("my--tool3-", "0.0.0")]
    #[case("a", "0.3.0-rc1")]
    #[case("a", "0.3.0-5-gabc123")]
    #[case("a", "0.3.0-rc1-5-gabc123")]
    fn product_agent_accepts_valid_name_and_version(#[case] name: &str, #[case] version: &str) {
        let agent = ProductAgent::new(name, version).unwrap();
        assert_eq!(agent.to_string(), format!("{name}/{version}"));
    }

    #[rstest::rstest]
    #[case("")]
    #[case("123")]
    #[case("3d-tool")]
    #[case("-tool")]
    #[case("nominal_matlab")]
    #[case("nominal.matlab")]
    #[case("nominal matlab")]
    #[case(" nominal-matlab")]
    #[case("café-tool")]
    #[case("nominal/matlab")]
    fn product_agent_rejects_invalid_name(#[case] name: &str) {
        assert_eq!(
            ProductAgent::new(name, "1.0.0"),
            Err(ProductAgentError::InvalidName(name.to_string()))
        );
    }

    #[rstest::rstest]
    #[case("")]
    #[case("dev")]
    #[case("v0.3.0")]
    #[case(" 0.3.0")]
    #[case("0.3.0-beta.1")]
    #[case("0.3.0-dirty")]
    #[case("0.3.0-rc1-dirty")]
    #[case("0.3.0+build.7")]
    #[case("0.3.0-5-gABC123")]
    fn product_agent_rejects_invalid_version(#[case] version: &str) {
        assert_eq!(
            ProductAgent::new("nominal-matlab", version),
            Err(ProductAgentError::InvalidVersion(version.to_string()))
        );
    }

    #[test]
    fn columnar_request_shares_time_series_headers_and_compression() {
        let token = BearerToken::new("test-token").unwrap();
        let rid = ResourceIdentifier::new("ri.catalog.main.dataset.test").unwrap();
        let timeseries = encode_request(b"protobuf payload", &token, &rid).unwrap();
        assert_eq!(
            timeseries.uri(),
            "/storage/writer/v1/nominal/ri.catalog.main.dataset.test"
        );
        let body = compress(b"protobuf payload").unwrap();
        let request = columnar_request(body, &token);
        assert_eq!(request.headers(), timeseries.headers());
        assert_eq!(request.method(), "POST");
        assert_eq!(request.uri(), COLUMNAR_PATH);
        assert_eq!(request.headers()["authorization"], "Bearer test-token");
        for request in [timeseries, request] {
            let AsyncRequestBody::Fixed(encoded) = request.into_body() else {
                panic!("request must be replayable");
            };
            assert_eq!(
                zstd::decode_all(encoded.as_ref()).unwrap(),
                b"protobuf payload"
            );
        }
    }
}
