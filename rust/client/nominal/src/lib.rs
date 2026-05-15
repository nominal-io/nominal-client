#![cfg_attr(docsrs, feature(doc_cfg))]
#![recursion_limit = "256"]

/// AI coding agent detection, shared with nominal-streaming so every Nominal client reports the
/// same values.
pub use nominal_streaming::ai_agent;
pub mod config;
pub mod core;
pub mod error;
#[cfg(feature = "smartcard")]
#[cfg_attr(docsrs, doc(cfg(feature = "smartcard")))]
pub mod smartcard;

pub use config::{CONFIG_VERSION, Config, Profile, default_config_path};
pub use core::{NominalClient, NominalClientBuilder, User, Workspace};
pub use error::{Error, Result};
pub use error::{FileStoreError, TransportError, UnexpectedError};
pub use nominal_streaming as streaming;
pub use rustls::client::ResolvesClientCert;
