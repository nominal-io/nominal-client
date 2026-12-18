//! Streaming timestamped log messages to Core or journal files.
//!
//! Like [`crate::stream::NominalDatasetStream`], a log stream batches writes, applies
//! backpressure and delivers complete requests through a consumer. Logs use a separate
//! columnar wire representation and journal JSONL fallback. Their limits count encoded
//! protobuf bytes as well as records, since messages and arguments vary in size.
//!
//! # Example: recording to a journal
//!
//! ```no_run
//! use std::collections::HashMap;
//! use nominal_streaming::log::NominalLogStream;
//!
//! # fn main() -> Result<(), Box<dyn std::error::Error>> {
//! let stream = NominalLogStream::builder()
//!     .stream_to_file("logs")
//!     .build()?;
//! let writer = stream.log_writer("application", HashMap::new());
//! writer.push(1_789_392_441_123_456_789, "Started")?;
//! let stats = stream.close()?;
//! assert_eq!(stats.backed_up_records, 1);
//! # Ok(())
//! # }
//! ```
//!
//! For Core delivery, configure [`NominalLogStreamBuilder::stream_to_core`] and
//! [`NominalLogStreamBuilder::with_file_fallback`]. Keep the supplied multi-thread Tokio
//! runtime alive until close completes. These APIs block; use a blocking context in async code.
//!
//! Enqueue accepts records into memory. [`NominalLogStream::flush`] and
//! [`NominalLogStream::close`] wait for delivery or preservation and report failures.
//! Acknowledged batches never go to fallback; an unconfirmed request may already exist in
//! Core, so retries or journal recovery can duplicate it. Buffered records are not crash-durable.

mod batch;
mod consumer;
mod journal;
mod stream;

use std::collections::HashMap;
use std::time::Duration;

pub use stream::NominalLogStream;
pub use stream::NominalLogStreamBuilder;
pub use stream::NominalLogWriter;

use crate::client::ProductAgent;

/// One log event. Integer timestamps are signed nanoseconds since the Unix epoch.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogRecord {
    pub timestamp_ns: i64,
    pub message: String,
    /// Arguments belong to this event, not to a telemetry series.
    pub args: HashMap<String, String>,
}

impl LogRecord {
    pub fn new(
        timestamp_ns: i64,
        message: impl Into<String>,
        args: HashMap<String, String>,
    ) -> Self {
        Self {
            timestamp_ns,
            message: message.into(),
            args,
        }
    }
}

/// Limits include ready and in-flight batches, so a stalled backend applies backpressure.
/// Uploads use the same Conjure HTTP client and retry policy as time-series streaming.
/// Construct with `Default` and customize its public fields before passing to the builder.
#[derive(Clone, Debug)]
#[non_exhaustive]
pub struct NominalLogStreamOpts {
    /// Maximum uncompressed protobuf request size, including all framing.
    pub max_request_bytes: usize,
    /// Encoded size of all records held in memory: pending, queued or in flight. Each record
    /// counts its own bytes; shared channel and request framing is not counted. Enqueue
    /// blocks while this is full.
    pub max_buffered_bytes: usize,
    /// Maximum number of records in one request.
    pub max_records_per_batch: usize,
    /// Maximum time a record waits in a partial batch before upload.
    pub max_request_delay: Duration,
    /// Number of threads that upload batches in parallel.
    pub num_upload_workers: usize,
    pub base_api_url: String,
    /// Program name and version at the start of the `User-Agent` header of every request the log
    /// stream sends. See [`ProductAgent`].
    pub user_agent: ProductAgent,
    /// Shared HTTP attempt timeouts and retry policy.
    pub transport: crate::client::TransportOptions,
    /// Deadline for HTTP attempts and retry sleeps, excluding queueing, encoding and fallback.
    pub delivery_timeout: Duration,
}

impl Default for NominalLogStreamOpts {
    fn default() -> Self {
        Self {
            max_request_bytes: 8 * 1024 * 1024,
            max_buffered_bytes: 64 * 1024 * 1024,
            max_records_per_batch: 10_000,
            max_request_delay: Duration::from_millis(250),
            num_upload_workers: 4,
            base_api_url: crate::client::PRODUCTION_API_URL.into(),
            user_agent: ProductAgent::default(),
            transport: crate::client::TransportOptions::default(),
            delivery_timeout: crate::client::DEFAULT_DELIVERY_TIMEOUT,
        }
    }
}

impl NominalLogStreamOpts {
    fn validate(&self) -> Result<(), LogStreamError> {
        self.transport
            .validate()
            .map_err(|e| LogStreamError::Invalid(e.into()))?;
        if self.max_request_bytes < 512
            || self.max_buffered_bytes < self.max_request_bytes
            || self.max_records_per_batch == 0
            || self.num_upload_workers == 0
            || self.max_request_delay.is_zero()
            || self.delivery_timeout.is_zero()
        {
            return Err(LogStreamError::Invalid(
                "invalid request, buffer, worker or timeout limits".into(),
            ));
        }
        Ok(())
    }
}

/// Cumulative delivery outcomes. Backup is preservation on disk, not backend acknowledgement.
#[derive(Clone, Debug, Default)]
pub struct LogStreamStats {
    pub accepted_records: u64,
    pub acknowledged_records: u64,
    pub backed_up_records: u64,
    pub failed_records: u64,
    /// Logical upload requests; retries inside the shared HTTP client are not counted separately.
    pub requests: u64,
    pub buffered_bytes: usize,
    pub last_error: Option<String>,
}

#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum LogStreamError {
    #[error("log stream is closed")]
    Closed,
    #[error("invalid log stream input: {0}")]
    Invalid(String),
    #[error("log delivery failed: {0}")]
    Delivery(String),
    #[error("log stream I/O failed: {0}")]
    Io(#[from] std::io::Error),
}

#[cfg(test)]
mod tests;
