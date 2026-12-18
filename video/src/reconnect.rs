use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::Ordering;

use log::error;
use log::info;
use log::warn;

use crate::error::VideoError;

/// Call `attempt` after each `retry_delay` until it succeeds or `stopped` is set.
///
/// An attempt returns true after a rebuild and false if another consumer already recovered.
/// Returns early with the error when `attempt` fails with a non-retryable error, or
/// with a `Config` error once `max_retries` attempts have failed.
pub(crate) fn retry_reconnect(
    cfg: &crate::args::ReconnectOptions,
    stopped: &AtomicBool,
    label: &str,
    mut attempt: impl FnMut() -> Result<bool, VideoError>,
) -> Result<(), VideoError> {
    let mut n = 0u32;
    loop {
        n += 1;
        if cfg.max_retries.map(|max| n > max).unwrap_or(false) {
            warn!("{label} max reconnect attempts reached, giving up");
            return Err(VideoError::Config("max reconnect attempts reached".into()));
        }

        info!(
            "{label} reconnecting in {:.1}s (attempt {n})",
            cfg.retry_delay.as_secs_f64()
        );

        // Interruptible sleep.
        let step = std::time::Duration::from_millis(100);
        let mut remaining = cfg.retry_delay;
        while remaining > std::time::Duration::ZERO {
            if stopped.load(Ordering::Relaxed) {
                return Ok(());
            }
            std::thread::sleep(remaining.min(step));
            remaining = remaining.saturating_sub(step);
        }
        if stopped.load(Ordering::Relaxed) {
            return Ok(());
        }

        match attempt() {
            Ok(rebuilt) => {
                if rebuilt {
                    info!("{label} reconnected");
                }
                return Ok(());
            }
            Err(e) if !e.is_retryable() => {
                error!("{label} reconnect failed, not retrying: {e}");
                return Err(e);
            }
            Err(e) => warn!("{label} reconnect failed: {e}"),
        }
    }
}

/// Holds the first stream-ending error from another thread for `Stream::run`.
#[derive(Clone, Default)]
pub(crate) struct FatalSlot(Arc<Mutex<Option<VideoError>>>);

impl FatalSlot {
    pub(crate) fn record(&self, error: VideoError) {
        if let Ok(mut fatal) = self.0.lock() {
            fatal.get_or_insert(error);
        }
    }

    pub(crate) fn take(&self) -> Option<VideoError> {
        self.0.lock().ok().and_then(|mut fatal| fatal.take())
    }
}
