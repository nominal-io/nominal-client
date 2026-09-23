use std::fmt;
use std::fmt::Debug;
use std::future::Future;
use std::sync::Arc;
use std::sync::LazyLock;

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
        Self::try_from_url(
            base_uri.parse::<url::Url>().unwrap(),
            &ProductAgent::default(),
        )
        .expect("Failed to create Nominal API clients")
    }

    pub fn try_from_url(base_url: Url, agent: &ProductAgent) -> Result<Self, Error> {
        let streaming = async_conjure_streaming_client(base_url.clone(), agent)?;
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

    pub async fn send(&self, mut req: WriteRequest<'_>) -> Result<Response<ResponseBody>, Error> {
        insert_ai_agent(&mut req, &self.ai_agent);
        self.streaming.send(req).await
    }

    /// Send from a synchronous worker thread, describing failures compactly.
    pub(crate) fn send_blocking(
        &self,
        handle: &tokio::runtime::Handle,
        req: WriteRequest<'_>,
    ) -> Result<(), String> {
        handle
            .block_on(self.send(req))
            .map(|_| ())
            .map_err(|e| crate::consumer::describe_request_error(&e))
    }
}

pub static PRODUCTION_CLIENTS: LazyLock<NominalApiClients> =
    LazyLock::new(|| NominalApiClients::from_uri(PRODUCTION_API_URL));

pub fn async_conjure_streaming_client(uri: Url, agent: &ProductAgent) -> Result<Client, Error> {
    Client::builder()
        .service("core-streaming-rs")
        .user_agent(user_agent(agent))
        .uri(uri)
        .connect_timeout(std::time::Duration::from_secs(1))
        .read_timeout(std::time::Duration::from_secs(2))
        .write_timeout(std::time::Duration::from_secs(2))
        .backoff_slot_size(std::time::Duration::from_millis(10))
        .max_num_retries(2)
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
