#![allow(clippy::too_many_arguments)] // this lint can die

pub mod args;
pub mod bus;
pub mod error;
pub mod log;
pub mod pipeline;
mod reconnect;
pub mod stream;
pub mod whip;

#[cfg(feature = "python")]
mod py;

pub use args::Codec;
pub use args::Resolution;
pub use args::Sink;
pub use args::Src;
pub use bus::BusOutcome;
pub use error::VideoError;
pub use pipeline::CreatePipeline;
pub use pipeline::DefaultPipeline;
pub use pipeline::SRC_BIN_NAME;
pub use pipeline::build_pipeline_core;
pub use stream::Frame;
pub use stream::Stream;
pub use whip::CredentialRefresh;
pub use whip::WhipCredentials;
