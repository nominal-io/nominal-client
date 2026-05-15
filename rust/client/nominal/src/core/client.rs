use std::sync::Arc;

use conjure_http::client::ConjureRuntime;
use conjure_object::BearerToken;
use conjure_runtime::{Agent, Client, UserAgent};
use nominal_api::objects::api::rids::WorkspaceRid;
use nominal_streaming::client::{ConjureClient, ProductAgent};
use rustls::client::ResolvesClientCert;

use crate::config::{Config, Profile};
use crate::core::rid::parse_rid;
use crate::core::{
    asset::AssetsClient, catalog::CatalogClient, checklist::ChecklistsClient, ingest::IngestClient,
    run::RunsClient, template::TemplatesClient, user::UsersClient,
    utils::api_base_url_to_app_base_url, workbook::WorkbooksClient, workspace::WorkspacesClient,
};
use crate::{Error, Result};

const SDK_USER_AGENT_NAME: &str = "nominal-rust";
const SDK_USER_AGENT_VERSION: &str = env!("CARGO_PKG_VERSION");
const DEFAULT_BASE_URL: &str = "https://api.gov.nominal.io/api";

#[derive(Clone)]
pub struct NominalClient {
    client: ConjureClient,
    runtime: Arc<ConjureRuntime>,
    token: BearerToken,
    workspace_rid: Option<WorkspaceRid>,
    base_url: String,
    grpc: crate::core::grpc::GrpcConnection,
}

impl std::fmt::Debug for NominalClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("NominalClient")
            .field("workspace_rid", &self.workspace_rid)
            .field("base_url", &self.base_url)
            .finish_non_exhaustive()
    }
}

impl NominalClient {
    pub fn builder(token: impl Into<String>) -> NominalClientBuilder {
        NominalClientBuilder::new(token)
    }

    pub fn from_profile(name: &str) -> Result<Self> {
        let config = Config::load()?;
        let profile = config
            .get_profile(name)
            .ok_or_else(|| Error::ProfileNotFound {
                name: name.to_string(),
            })?;
        Self::from_profile_config(profile)
    }

    /// Create a client from the profile named by the `NOMINAL_PROFILE` environment variable.
    /// Returns an error if the variable is not set.
    pub fn from_profile_env() -> Result<Self> {
        let name = std::env::var("NOMINAL_PROFILE").map_err(|_| Error::EnvVarNotSet {
            name: "NOMINAL_PROFILE",
        })?;
        Self::from_profile(&name)
    }

    pub fn from_profile_config(profile: &Profile) -> Result<Self> {
        NominalClientBuilder::from_profile_config(profile).build()
    }

    pub fn base_url(&self) -> &str {
        &self.base_url
    }

    pub fn workspace_rid(&self) -> Option<&str> {
        self.workspace_rid.as_ref().map(|w| w.0.as_str())
    }

    /// Access run operations.
    pub fn runs(&self) -> RunsClient {
        RunsClient::new(
            self.client.clone(),
            &self.runtime,
            self.token.clone(),
            self.workspace_rid.clone(),
            api_base_url_to_app_base_url(&self.base_url),
        )
    }

    /// Access asset operations.
    pub fn assets(&self) -> AssetsClient {
        AssetsClient::new(
            self.client.clone(),
            &self.runtime,
            self.token.clone(),
            self.workspace_rid.clone(),
            api_base_url_to_app_base_url(&self.base_url),
        )
    }

    /// Access user operations.
    pub fn users(&self) -> UsersClient {
        UsersClient::new(self.client.clone(), &self.runtime, self.token.clone())
    }

    /// Access workspace operations.
    pub fn workspaces(&self) -> WorkspacesClient {
        WorkspacesClient::new(self.client.clone(), &self.runtime, self.token.clone())
    }

    /// Access catalog operations: datasets, videos, and connections.
    pub fn catalog(&self) -> CatalogClient {
        CatalogClient::new(
            self.client.clone(),
            &self.runtime,
            self.token.clone(),
            self.workspace_rid.clone(),
            api_base_url_to_app_base_url(&self.base_url),
        )
    }

    /// Access template operations.
    pub fn templates(&self) -> TemplatesClient {
        TemplatesClient::new(
            self.client.clone(),
            &self.runtime,
            self.token.clone(),
            api_base_url_to_app_base_url(&self.base_url),
        )
    }

    /// Access checklist operations.
    pub fn checklists(&self) -> ChecklistsClient {
        ChecklistsClient::new(
            self.client.clone(),
            &self.runtime,
            self.token.clone(),
            self.workspace_rid.clone(),
            api_base_url_to_app_base_url(&self.base_url),
        )
    }

    /// Access workbook operations.
    pub fn workbooks(&self) -> WorkbooksClient {
        WorkbooksClient::new(
            self.client.clone(),
            &self.runtime,
            self.token.clone(),
            self.workspace_rid.clone(),
            api_base_url_to_app_base_url(&self.base_url),
        )
    }

    /// Access drive operations in the Nominal file store.
    pub fn drives(&self) -> crate::core::fs::DrivesClient {
        crate::core::fs::DrivesClient::new(&self.grpc, self.workspace_rid.clone())
    }

    /// Access file operations scoped to `drive_rid` in the Nominal file store.
    pub fn files(&self, drive_rid: impl Into<String>) -> crate::core::fs::DriveFilesClient {
        crate::core::fs::DriveFilesClient::new(
            &self.grpc,
            self.client.clone(),
            self.runtime.clone(),
            self.token.clone(),
            self.workspace_rid.clone(),
            drive_rid,
        )
    }

    /// Access ingest operations: uploading files and triggering ingest jobs.
    pub fn ingest(&self) -> IngestClient {
        IngestClient::new(
            self.client.clone(),
            &self.runtime,
            self.token.clone(),
            self.workspace_rid.clone(),
            self.tls_resolver.clone(),
        )
    }
}

/// Builds a [`NominalClient`] when callers need to customize optional client settings.
///
/// The default base URL is `https://api.gov.nominal.io/api`, and the default
/// user agent is `nominal-rust/<crate version>`.
pub struct NominalClientBuilder {
    base_url: String,
    token: String,
    workspace_rid: Option<String>,
    user_agent_name: String,
    user_agent_version: String,
    tls_resolver: Option<Arc<dyn ResolvesClientCert>>,
}

impl NominalClientBuilder {
    fn new(token: impl Into<String>) -> Self {
        Self {
            base_url: DEFAULT_BASE_URL.to_string(),
            token: token.into(),
            workspace_rid: None,
            user_agent_name: SDK_USER_AGENT_NAME.to_string(),
            user_agent_version: SDK_USER_AGENT_VERSION.to_string(),
            tls_resolver: None,
        }
    }

    pub fn from_profile_config(profile: &Profile) -> Self {
        Self::new(profile.token())
            .base_url(profile.base_url())
            .workspace_rid(profile.workspace_rid().map(ToString::to_string))
    }

    /// Override the default base URL.
    pub fn base_url(mut self, base_url: impl Into<String>) -> Self {
        self.base_url = base_url.into();
        self
    }

    pub fn workspace_rid(mut self, workspace_rid: Option<String>) -> Self {
        self.workspace_rid = workspace_rid;
        self
    }

    /// Override the default `User-Agent` value.
    ///
    /// The generated header starts with `name/version`. [`Self::build`] returns
    /// [`Error::InvalidUserAgent`] unless the name and version satisfy [`ProductAgent::new`].
    pub fn user_agent(mut self, name: &str, version: &str) -> Self {
        self.user_agent_name = name.to_string();
        self.user_agent_version = version.to_string();
        self
    }

    /// Enable CAC / PIV smartcard mTLS using the provided token backend.
    ///
    /// `backend` is the initialized PKCS#11 session wrapper returned by
    /// `nominal::core::smartcard::load_pkcs11_backend` (implemented in a
    /// subsequent PR). Once set, every connection — both to the Nominal API
    /// via conjure-runtime and to S3 during multipart uploads — will present
    /// the smartcard client certificate.
    pub fn smartcard_backend(mut self, backend: Arc<dyn TokenBackend>) -> Self {
        self.tls_resolver = Some(Arc::new(SmartcardCertResolver::new(backend)));
        self
    }

    pub fn build(self) -> Result<NominalClient> {
        let user_agent = ProductAgent::new(&self.user_agent_name, &self.user_agent_version)
            .map_err(|e| Error::InvalidUserAgent {
                reason: e.to_string(),
            })?;
        let bearer_token = create_bearer_token(&self.token)?;
        let client = create_client(&self.base_url, &user_agent, self.tls_resolver)?;
        let grpc = crate::core::grpc::GrpcConnection::connect_lazy(
            &self.base_url,
            &bearer_token,
            &user_agent,
        )?;
        let workspace_rid = self
            .workspace_rid
            .as_deref()
            .map(parse_rid::<WorkspaceRid>)
            .transpose()?;
        Ok(NominalClient {
            client,
            runtime: Arc::new(ConjureRuntime::default()),
            token: bearer_token,
            workspace_rid,
            base_url: self.base_url,
            grpc,
        })
    }
}

fn create_bearer_token(token: &str) -> Result<BearerToken> {
    BearerToken::new(token).map_err(|e| Error::InvalidBearerToken {
        reason: e.to_string(),
    })
}

fn create_client(
    url: &str,
    user_agent: &ProductAgent,
    tls_resolver: Option<Arc<dyn ResolvesClientCert>>,
) -> Result<ConjureClient> {
    let uri = url.try_into().map_err(|e| Error::InvalidServiceUrl {
        url: url.to_string(),
        reason: format!("{e:?}"),
    })?;

    let mut builder = Client::builder()
        .service(SDK_USER_AGENT_NAME)
        .user_agent(UserAgent::new(Agent::new(
            user_agent.name(),
            user_agent.version(),
        )))
        .uri(uri);
    if let Some(resolver) = tls_resolver {
        builder = builder.client_cert_resolver(resolver);
    }
    let client = builder.build()?;
    Ok(ConjureClient::new(client))
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sdk_user_agent_is_a_valid_product_agent() {
        let agent = ProductAgent::new(SDK_USER_AGENT_NAME, SDK_USER_AGENT_VERSION)
            .expect("SDK user agent name and crate version must be valid");

        assert_eq!(
            agent.to_string(),
            format!("{SDK_USER_AGENT_NAME}/{SDK_USER_AGENT_VERSION}")
        );
    }

    #[tokio::test]
    async fn conjure_requests_send_the_product_as_user_agent_and_the_ai_agent_header() {
        use wiremock::matchers::any;
        use wiremock::{Mock, MockServer, ResponseTemplate};

        let server = MockServer::start().await;
        Mock::given(any())
            .respond_with(ResponseTemplate::new(404))
            .mount(&server)
            .await;
        let client = NominalClient::builder("token")
            .base_url(format!("{}/api", server.uri()))
            .user_agent("nominal-cli", "1.2.3")
            .build()
            .unwrap();

        assert!(client.users().who_am_i().await.is_err());

        let requests = server.received_requests().await.unwrap();
        let [request] = requests.as_slice() else {
            panic!("expected one request: {requests:?}");
        };
        let user_agent = request.headers.get("user-agent").unwrap().to_str().unwrap();
        let tokens: Vec<&str> = user_agent.split_whitespace().collect();
        assert_eq!(tokens[0], "nominal-cli/1.2.3", "{user_agent:?}");
        assert!(
            tokens.last().unwrap().starts_with("conjure-rust-runtime/"),
            "{user_agent:?}"
        );
        assert_eq!(
            request.headers.get(crate::ai_agent::AI_AGENT_HEADER),
            Some(&crate::ai_agent::ai_agent_header_value()),
        );
    }

    #[test]
    fn build_rejects_invalid_user_agent_name() {
        let result = NominalClientBuilder::new("token")
            .user_agent("nominal_cli", "1.2.3")
            .build();

        assert!(matches!(result, Err(Error::InvalidUserAgent { .. })));
    }

    #[test]
    fn build_rejects_invalid_user_agent_version() {
        let result = NominalClientBuilder::new("token")
            .user_agent("nominal-cli", "1.2.3-beta.1")
            .build();

        assert!(matches!(result, Err(Error::InvalidUserAgent { .. })));
    }

    #[test]
    fn builder_defaults_base_url() {
        let builder = NominalClientBuilder::new("token");

        assert_eq!(builder.base_url, DEFAULT_BASE_URL);
    }

    #[test]
    fn builder_without_smartcard_has_no_resolver() {
        let builder = NominalClientBuilder::new("token");
        assert!(builder.tls_resolver.is_none());
    }

    #[test]
    fn builder_with_smartcard_backend_sets_resolver() {
        use crate::core::smartcard::{SmartcardCertResolver, TokenBackend};
        use rustls::pki_types::CertificateDer;
        use rustls::{SignatureAlgorithm, SignatureScheme};

        struct StubBackend;
        impl TokenBackend for StubBackend {
            fn cert_chain(&self) -> Vec<CertificateDer<'static>> {
                vec![CertificateDer::from(vec![0x30, 0x03, 0x00, 0x00, 0x00])]
            }
            fn supported_schemes(&self) -> Vec<SignatureScheme> {
                vec![SignatureScheme::RSA_PSS_SHA256]
            }
            fn algorithm(&self) -> SignatureAlgorithm {
                SignatureAlgorithm::RSA
            }
            fn sign_raw(&self, _: SignatureScheme, msg: &[u8]) -> crate::Result<Vec<u8>> {
                Ok(msg.to_vec())
            }
        }

        let builder = NominalClientBuilder::new("token").smartcard_backend(Arc::new(StubBackend));
        assert!(builder.tls_resolver.is_some());
        assert!(builder.tls_resolver.unwrap().has_certs());
    }

    #[tokio::test]
    async fn builder_with_resolver_builds_successfully() {
        // Verify the resolver wires through to conjure-runtime: build() constructs
        // the rustls ClientConfig eagerly (consuming the resolver), so this
        // exercises the wiring without making a network connection.
        let result = NominalClientBuilder::new("validtoken123")
            .base_url("https://api.example.com/api")
            .smartcard_backend(Arc::new(StubBackend))
            .build();
        assert!(result.is_ok(), "build failed: {result:?}");
    }
}
