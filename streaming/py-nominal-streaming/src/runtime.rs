//! Helpers for managing the tokio runtime that backs a stream's uploader for the lifespan of a
//! stream used by python.
//!
//! Note that data does *not* travel through this runtime. `NominalDatasetStream::enqueue` is
//! synchronous -- a buffer lock and a `Vec` push -- so python threads call it directly and the
//! runtime is only ever used by the uploader to issue requests.

use std::thread::JoinHandle;
use std::thread::{self};

use anyhow::anyhow;
use anyhow::Result;
use nominal_streaming::prelude::NominalDatasetStream;
use tokio::runtime::Builder;
use tokio::sync::oneshot;
use tracing::error;
use tracing::info;
use tracing::warn;

use crate::lazy_dataset_stream_builder::CloseUpload;
use crate::lazy_dataset_stream_builder::LazyDatasetStreamBuilder;

/// Runtime worker count when no options are given and the CPU count cannot be determined.
const FALLBACK_RUNTIME_WORKERS: usize = 2;

/// The parts of a running stream that the python-facing layer needs to interact with.
pub struct StreamRuntime {
    /// The underlying stream. Points are pushed straight into this from whichever python thread
    /// called `enqueue`.
    ///
    /// Owned rather than shared: dropping it is what drains the stream, so a stray clone would turn
    /// that drain into a silent no-op. Note also that it must drop before `shutdown_tx` -- the
    /// uploader runs its final requests on the runtime that sender shuts down -- which is why
    /// `close` takes both apart explicitly rather than relying on field order.
    pub stream: NominalDatasetStream,
    /// Fire to let the runtime thread drop its tokio runtime and exit.
    ///
    /// Must not be fired until `stream` has been dropped: the uploader issues its requests on that
    /// runtime, including the ones that drain the final buffers.
    pub shutdown_tx: oneshot::Sender<()>,
    /// Uploads the fallback file from `close()`, when `with_upload_on_close` is set. Runs on the
    /// same runtime, so it too must finish before `shutdown_tx` fires.
    pub close_upload: Option<CloseUpload>,
}

/// Start a background thread owning a tokio runtime for the stream's uploader, build the stream on
/// that runtime, and hand the stream back to the caller.
pub fn spawn_runtime_worker(
    builder: LazyDatasetStreamBuilder,
) -> Result<(JoinHandle<()>, StreamRuntime)> {
    let mut unknown_parallelism = None;
    let num_workers = match &builder.opts {
        Some(opts) => {
            if opts.num_runtime_workers == 0 {
                return Err(anyhow!(
                    "Number of runtime workers must be greater than zero"
                ));
            }
            if opts.num_runtime_workers < opts.inner.request_dispatcher_tasks {
                return Err(anyhow!(
                    "Number of runtime workers must be at least as large as the number of request dispatcher tasks ({} < {})",
                    opts.num_runtime_workers,
                    opts.inner.request_dispatcher_tasks,
                ));
            }
            opts.num_runtime_workers
        }
        None => match thread::available_parallelism() {
            Ok(n) => n.get(),
            Err(e) => {
                unknown_parallelism = Some(e);
                FALLBACK_RUNTIME_WORKERS
            }
        },
    };

    let (rt_info_tx, rt_info_rx) = crossbeam_channel::bounded::<Result<StreamRuntime>>(1);

    let join = thread::spawn(move || {
        let runtime = match Builder::new_multi_thread()
            .enable_all()
            .thread_name("nominal-stream-runtime")
            .worker_threads(num_workers)
            .build()
        {
            Ok(runtime) => runtime,
            Err(e) => {
                let _ = rt_info_tx.send(Err(anyhow!("Failed to start tokio runtime: {e}")));
                return;
            }
        };

        let (shutdown_tx, shutdown_rx) = oneshot::channel::<()>();

        // Build the stream on this runtime's handle and hand it to the caller. This thread keeps no
        // reference of its own, so the caller's drop is what drains the stream.
        let built = builder
            .build(runtime.handle().clone())
            .and_then(|stream| Ok((stream, builder.close_upload(runtime.handle().clone())?)));
        // Logged here because building the stream is what sets up logging.
        if let Some(e) = unknown_parallelism {
            warn!(
                "Could not determine the number of available CPUs ({e}); using {FALLBACK_RUNTIME_WORKERS} runtime workers"
            );
        }
        match built {
            Ok((stream, close_upload)) => {
                let _ = rt_info_tx.send(Ok(StreamRuntime {
                    stream,
                    shutdown_tx,
                    close_upload,
                }));
            }
            Err(e) => {
                error!("Failed to start underlying stream: {e}");
                let _ = rt_info_tx.send(Err(e));
                return;
            }
        }

        // Hold the runtime open until close() says the uploader is finished with it.
        info!("Runtime thread parked awaiting shutdown");
        runtime.block_on(async move {
            let _ = shutdown_rx.await;
        });
        info!("Runtime thread shutting down");
    });

    let rt_info = rt_info_rx
        .recv()
        .map_err(|_| anyhow!("Runtime thread exited before the stream started"))??;

    info!("Runtime worker successfully started");
    Ok((join, rt_info))
}
