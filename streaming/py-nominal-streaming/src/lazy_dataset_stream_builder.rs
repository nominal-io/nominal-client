use std::path::Path;
use std::path::PathBuf;
use std::time::Duration;

use anyhow::anyhow;
use anyhow::Result;
use nominal_streaming::client::NominalApiClients;
use nominal_streaming::prelude::*;
use nominal_streaming::stream::NominalDatasetStreamBuilder;
use nominal_streaming::upload::FallbackUploader;
use nominal_streaming::upload::UploaderOpts;

use crate::nominal_stream_opts::PyNominalStreamOpts;

#[derive(Clone)]
pub struct CoreTarget {
    pub token: BearerToken,
    pub rid: ResourceIdentifier,
}

#[derive(Clone)]
pub struct FileTarget {
    pub path: PathBuf,
}

#[derive(Clone, Default)]
pub struct StreamTargets {
    pub core_target: Option<CoreTarget>,
    pub file_target: Option<FileTarget>,
    pub file_fallback: Option<PathBuf>,
}

/// Simple wrapper around a NominalDatasetStreamBuilder that allows for lazily configuring
/// streaming to core vs. files without a tokio runtime readily available.
#[derive(Clone, Default)]
pub struct LazyDatasetStreamBuilder {
    pub log_level: Option<String>,
    pub opts: Option<PyNominalStreamOpts>,
    pub targets: StreamTargets,
    /// Upload the fallback file from `close()`, giving up after this long.
    pub upload_on_close: Option<Duration>,
}

/// Uploads the fallback file when the python stream is closed with `close()`.
pub struct CloseUpload {
    uploader: FallbackUploader<BearerToken>,
    handle: tokio::runtime::Handle,
    timeout: Duration,
}

impl CloseUpload {
    /// Blocks the calling thread, which must not be a runtime thread, until the upload finishes,
    /// fails, or times out.
    pub fn run(&self, path: &Path, dataset_rid: &ResourceIdentifier) -> Result<()> {
        let upload = self.uploader.upload(path, dataset_rid);
        match self
            .handle
            .block_on(async { tokio::time::timeout(self.timeout, upload).await })
        {
            Ok(Ok(_)) => Ok(()),
            Ok(Err(e)) => Err(anyhow!(
                "failed to upload fallback file {}: {e}",
                path.display()
            )),
            Err(_) => Err(anyhow!(
                "timed out after {:?} uploading fallback file {}",
                self.timeout,
                path.display()
            )),
        }
    }
}

impl LazyDatasetStreamBuilder {
    pub fn build(&self, handle: tokio::runtime::Handle) -> Result<NominalDatasetStream> {
        // The underlying builder rejects this too, but names the Rust builder methods.
        if self.targets.core_target.is_none() && self.targets.file_target.is_none() {
            return Err(anyhow!(
                "no streaming target configured; call with_core_consumer(...) or to_file(...)"
            ));
        }

        let mut builder = NominalDatasetStreamBuilder::new();

        if let Some(core_target) = &self.targets.core_target {
            builder =
                builder.stream_to_core(core_target.token.clone(), core_target.rid.clone(), handle);
        }

        if let Some(file_target) = &self.targets.file_target {
            builder = builder.stream_to_file(file_target.path.clone());
        }

        if self.upload_on_close.is_some()
            && (self.targets.core_target.is_none() || self.targets.file_fallback.is_none())
        {
            return Err(anyhow!(
                "with_upload_on_close requires with_core_consumer(...) and with_file_fallback(...)"
            ));
        }

        if let Some(file_fallback) = &self.targets.file_fallback {
            builder = builder.with_file_fallback(file_fallback);
        }

        if let Some(log_level) = &self.log_level {
            builder = builder.enable_logging_with_directive(log_level);
        }

        if let Some(opts) = &self.opts {
            builder = builder.with_options(opts.inner.clone());
        }

        Ok(builder.try_build()?)
    }

    /// The uploader `close()` runs on the fallback file, when `with_upload_on_close` is set.
    pub fn close_upload(&self, handle: tokio::runtime::Handle) -> Result<Option<CloseUpload>> {
        let (Some(timeout), Some(core_target)) = (self.upload_on_close, &self.targets.core_target)
        else {
            return Ok(None);
        };
        let stream_opts = self
            .opts
            .as_ref()
            .map(|opts| opts.inner.clone())
            .unwrap_or_default();
        let url = stream_opts.base_api_url.parse::<url::Url>()?;
        let clients = NominalApiClients::try_from_url(url, &stream_opts.user_agent)
            .map_err(|e| anyhow!("failed to create upload clients: {}", e.cause()))?;
        Ok(Some(CloseUpload {
            uploader: FallbackUploader::new(
                clients,
                handle.clone(),
                core_target.token.clone(),
                UploaderOpts::default(),
            ),
            handle,
            timeout,
        }))
    }
}
