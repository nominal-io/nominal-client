use std::sync::Arc;
use std::sync::Mutex;
use std::sync::atomic::AtomicBool;
use std::sync::atomic::AtomicU64;
use std::sync::atomic::Ordering;

use futures::channel::oneshot;
use gstreamer as gst;
use gstreamer::glib;
use gstreamer::prelude::*;
use gstreamer_sdp as gst_sdp;
use gstreamer_video as gst_video;
use gstreamer_webrtc as gst_webrtc;
use log::debug;
use log::info;
use log::warn;
use reqwest;
use takecell::TakeOwnCell;

use crate::error::VideoError;

/// A WHIP endpoint and the bearer token to send with it.
#[derive(Clone)]
pub struct WhipCredentials {
    pub endpoint: String,
    pub token: Option<String>,
}

type RefreshFn = dyn Fn() -> Result<WhipCredentials, String> + Send + Sync;

/// Hook that fetches fresh WHIP credentials after the server rejects the current ones.
///
/// Clones share the hook and the newest credentials it returned, so every later
/// negotiation with the same sink starts from those.
#[derive(Clone)]
pub struct CredentialRefresh {
    hook: Arc<RefreshFn>,
    latest: Arc<Mutex<Option<WhipCredentials>>>,
}

impl CredentialRefresh {
    pub fn new(hook: impl Fn() -> Result<WhipCredentials, String> + Send + Sync + 'static) -> Self {
        Self {
            hook: Arc::new(hook),
            latest: Arc::new(Mutex::new(None)),
        }
    }

    fn latest(&self) -> Option<WhipCredentials> {
        self.latest
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .clone()
    }

    fn set_latest(&self, credentials: WhipCredentials) {
        *self.latest.lock().unwrap_or_else(|e| e.into_inner()) = Some(credentials);
    }
}

// `dyn Fn` has no Debug; this also keeps refreshed tokens out of `Sink`'s Debug output.
impl std::fmt::Debug for CredentialRefresh {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("CredentialRefresh").finish_non_exhaustive()
    }
}

/// Perform WHIP (WebRTC-HTTP Ingestion Protocol) negotiation
///
/// This function:
/// 1. Configures STUN server if provided
/// 2. Creates a WebRTC offer
/// 3. Waits for ICE gathering to complete
/// 4. Sends the offer via HTTP POST to the WHIP endpoint
/// 5. Receives the answer and sets it as remote description
///
/// # Arguments
/// * `webrtcbin` - The GStreamer webrtcbin element
/// * `endpoint` - WHIP endpoint URL
/// * `token` - Optional bearer token for authentication
/// * `refresh` - Optional hook called once for new credentials if the server answers 401/403
/// * `stun_server` - Optional STUN server (e.g., "stun:stun.l.google.com:19302")
pub async fn negotiate_whip(
    webrtcbin: &gst::Element,
    endpoint: &str,
    token: Option<&str>,
    refresh: Option<&CredentialRefresh>,
    stun_server: Option<&str>,
    disconnect_grace: std::time::Duration,
) -> Result<(), VideoError> {
    // Configure STUN server if provided
    if let Some(stun) = stun_server {
        webrtcbin.set_property("stun-server", stun);
    }

    // Disable UPnP on the ICE agent — avoids 9s stall waiting for router response
    let webrtc_ice = webrtcbin.property::<glib::Object>("ice-agent");
    let nice_agent = webrtc_ice.property::<glib::Object>("agent");
    nice_agent.set_property("upnp", false);
    // Enable consent checks so a dead WHIP peer is surfaced as a connectivity
    // failure instead of relying on slower keepalive heuristics alone.
    if nice_agent
        .find_property("consent-freshness")
        .map(|p| {
            p.flags().contains(glib::ParamFlags::WRITABLE)
                && !p.flags().contains(glib::ParamFlags::CONSTRUCT_ONLY)
        })
        .unwrap_or(false)
    {
        nice_agent.set_property("consent-freshness", true);
    } else {
        debug!(
            "[WHIP] ICE agent consent-freshness property is unavailable or not runtime-writable, skipping"
        );
    }
    // Switch keepalives from STUN binding indications (no reply) to binding
    // requests (reply required) so we detect a dead peer.
    if nice_agent
        .find_property("keepalive-conncheck")
        .map(|p| {
            p.flags().contains(glib::ParamFlags::WRITABLE)
                && !p.flags().contains(glib::ParamFlags::CONSTRUCT_ONLY)
        })
        .unwrap_or(false)
    {
        nice_agent.set_property("keepalive-conncheck", true);
    } else {
        info!(
            "[WHIP] ICE agent keepalive-conncheck property is unavailable or not runtime-writable, skipping"
        );
    }
    // Keep the retry budget explicit so liveness behavior stays consistent
    // across libnice versions and distro defaults.
    if nice_agent
        .find_property("stun-max-retransmissions")
        .map(|p| {
            p.flags().contains(glib::ParamFlags::WRITABLE)
                && !p.flags().contains(glib::ParamFlags::CONSTRUCT_ONLY)
        })
        .unwrap_or(false)
    {
        nice_agent.set_property("stun-max-retransmissions", 3u32);
    } else {
        info!(
            "[WHIP] ICE agent stun-max-retransmissions property is unavailable or not runtime-writable, skipping"
        );
    }

    // Channel for receiving the offer
    let (tx, rx) = oneshot::channel();

    // Set up ICE gathering complete detection
    let (ice_tx, ice_rx) = oneshot::channel();
    let ice_tx = TakeOwnCell::new(ice_tx);

    webrtcbin.connect("notify::ice-gathering-state", false, move |values| {
        let webrtcbin = values[0].get::<gst::Element>().unwrap();
        let state =
            webrtcbin.property::<gst_webrtc::WebRTCICEGatheringState>("ice-gathering-state");

        if state == gst_webrtc::WebRTCICEGatheringState::Complete
            && let Some(tx) = ice_tx.take()
        {
            let _ = tx.send(());
        }
        None
    });

    // Create offer
    let promise = gst::Promise::with_change_func(move |reply| {
        let reply = reply.expect("No Reply");

        if let Some(reply) = reply {
            let offer = reply
                .value("offer")
                .unwrap()
                .get::<gst_webrtc::WebRTCSessionDescription>()
                .expect("No offer");
            tx.send(offer).unwrap();
        }
    });

    webrtcbin.emit_by_name::<()>("create-offer", &[&None::<gst::Structure>, &promise]);

    // Wait for offer to be created
    let offer = rx.await.map_err(|e| VideoError::Whip(e.to_string()))?;

    // Set local description
    webrtcbin.emit_by_name::<()>("set-local-description", &[&offer, &None::<gst::Promise>]);

    // Wait for ICE gathering to complete
    tokio::time::timeout(std::time::Duration::from_secs(10), ice_rx)
        .await
        .map_err(|_| VideoError::Whip("ICE gathering timed out after 10s".into()))?
        .map_err(|e| VideoError::Whip(e.to_string()))?;

    // Get the updated local description with ICE candidates included
    let local_desc = webrtcbin
        .property::<Option<gst_webrtc::WebRTCSessionDescription>>("local-description")
        .expect("No local description after ICE gathering");

    let answer_sdp = post_offer_with_refresh(
        endpoint,
        token,
        refresh,
        local_desc.sdp().as_text().unwrap(),
    )
    .await?;
    // Parse and set answer as remote description
    let answer = gst_webrtc::WebRTCSessionDescription::new(
        gst_webrtc::WebRTCSDPType::Answer,
        gst_sdp::SDPMessage::parse_buffer(answer_sdp.as_bytes()).unwrap(),
    );

    // Set up connection state monitoring before setting remote description
    let (conn_tx, conn_rx) = oneshot::channel::<Result<(), VideoError>>();
    let conn_tx = TakeOwnCell::new(conn_tx);
    let connected = Arc::new(AtomicBool::new(false));
    let connected_clone = connected.clone();
    // Ensures only one error is posted to the bus if multiple signals fire.
    let error_posted = Arc::new(AtomicBool::new(false));
    let error_posted_for_ice = error_posted.clone();
    let error_posted_for_disconnect = error_posted.clone();
    let disconnect_epoch = Arc::new(AtomicU64::new(0));
    let disconnect_epoch_for_conn = disconnect_epoch.clone();
    let disconnect_epoch_for_ice = disconnect_epoch.clone();

    webrtcbin.connect("notify::connection-state", false, move |values| {
        let webrtcbin = values[0].get::<gst::Element>().unwrap();
        let state = webrtcbin.property::<gst_webrtc::WebRTCPeerConnectionState>("connection-state");
        let already_connected = connected_clone.load(Ordering::SeqCst);

        match state {
            gst_webrtc::WebRTCPeerConnectionState::Connecting => {
                info!("[WHIP] ICE connecting...");
            }
            gst_webrtc::WebRTCPeerConnectionState::Connected => {
                info!("[WHIP] Connected");
                connected_clone.store(true, Ordering::SeqCst);
                disconnect_epoch_for_conn.fetch_add(1, Ordering::SeqCst);
                let event = gst_video::UpstreamForceKeyUnitEvent::builder()
                    .all_headers(true)
                    .build();
                webrtcbin.send_event(event);
                if let Some(tx) = conn_tx.take() {
                    let _ = tx.send(Ok(()));
                }
            }
            // Disconnected is transient — ICE can recover on its own, so we ignore it here.
            // Failed/Closed are terminal — fallback in case ICE state never reaches Failed.
            gst_webrtc::WebRTCPeerConnectionState::Failed
            | gst_webrtc::WebRTCPeerConnectionState::Closed => {
                if already_connected {
                    if error_posted
                        .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                        .is_ok()
                    {
                        disconnect_epoch_for_conn.fetch_add(1, Ordering::SeqCst);
                        warn!("[WHIP] Connection {state:?}, reconnecting");
                        let _ = webrtcbin.post_message(
                            gst::message::Error::builder(
                                gst::LibraryError::Failed,
                                "WHIP connection lost",
                            )
                            .src(&webrtcbin)
                            .build(),
                        );
                    }
                } else if let Some(tx) = conn_tx.take() {
                    let _ = tx.send(Err(VideoError::Whip(format!("peer connection {state:?}"))));
                }
            }
            gst_webrtc::WebRTCPeerConnectionState::Disconnected if already_connected => {
                let epoch = disconnect_epoch_for_conn.fetch_add(1, Ordering::SeqCst) + 1;
                schedule_disconnect_check(
                    &webrtcbin,
                    disconnect_grace,
                    epoch,
                    &disconnect_epoch_for_conn,
                    &error_posted_for_disconnect,
                );
            }
            _ => {}
        }
        None
    });

    // ICE-level detection: fires faster and more reliably than peer connection-state
    // when the remote disappears. Only react to Failed (terminal) — Disconnected is
    // transient and can self-recover.
    let connected_for_ice = connected.clone();
    webrtcbin.connect("notify::ice-connection-state", false, move |values| {
        let webrtcbin = values[0].get::<gst::Element>().unwrap();
        let state =
            webrtcbin.property::<gst_webrtc::WebRTCICEConnectionState>("ice-connection-state");
        if connected_for_ice.load(Ordering::SeqCst) {
            if state == gst_webrtc::WebRTCICEConnectionState::Failed {
                if error_posted_for_ice
                    .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
                    .is_ok()
                {
                    disconnect_epoch_for_ice.fetch_add(1, Ordering::SeqCst);
                    warn!("[WHIP] ICE failed, reconnecting");
                    let _ = webrtcbin.post_message(
                        gst::message::Error::builder(gst::LibraryError::Failed, "WHIP ICE lost")
                            .src(&webrtcbin)
                            .build(),
                    );
                }
            } else if state == gst_webrtc::WebRTCICEConnectionState::Disconnected {
                let epoch = disconnect_epoch_for_ice.fetch_add(1, Ordering::SeqCst) + 1;
                schedule_disconnect_check(
                    &webrtcbin,
                    disconnect_grace,
                    epoch,
                    &disconnect_epoch_for_ice,
                    &error_posted_for_ice,
                );
            } else if state == gst_webrtc::WebRTCICEConnectionState::Connected {
                disconnect_epoch_for_ice.fetch_add(1, Ordering::SeqCst);
            }
        }
        None
    });

    webrtcbin.emit_by_name::<()>("set-remote-description", &[&answer, &None::<gst::Promise>]);

    tokio::time::timeout(std::time::Duration::from_secs(30), conn_rx)
        .await
        .map_err(|_| VideoError::Whip("connection timed out after 30s".into()))?
        .map_err(|e| VideoError::Whip(e.to_string()))?
}

/// POST the SDP offer, and on a 401/403 POST it once more with credentials from `refresh`.
///
/// Starts from the credentials `refresh` last returned, if any. A rejection of the
/// refreshed credentials is returned as is, so it stays non-retryable.
async fn post_offer_with_refresh(
    endpoint: &str,
    token: Option<&str>,
    refresh: Option<&CredentialRefresh>,
    sdp: String,
) -> Result<String, VideoError> {
    let Some(refresh) = refresh else {
        return post_offer(endpoint, token, sdp).await;
    };
    let result = match refresh.latest() {
        Some(latest) => post_offer(&latest.endpoint, latest.token.as_deref(), sdp.clone()).await,
        None => post_offer(endpoint, token, sdp.clone()).await,
    };
    let Err(VideoError::WhipAuth { status, .. }) = &result else {
        return result;
    };
    warn!("[WHIP] server rejected credentials ({status}), requesting fresh ones");

    // The hook may block on its own HTTP call.
    let hook = Arc::clone(&refresh.hook);
    let credentials = tokio::task::spawn_blocking(move || hook())
        .await
        .map_err(|_| VideoError::Whip("credential refresh panicked".into()))?
        .map_err(|e| VideoError::Whip(format!("credential refresh failed: {e}")))?;
    refresh.set_latest(credentials.clone());
    post_offer(&credentials.endpoint, credentials.token.as_deref(), sdp).await
}

/// POST the SDP offer to the WHIP endpoint and return the answer SDP.
///
/// 401 and 403 map to [`VideoError::WhipAuth`]; every other failure is [`VideoError::Whip`].
async fn post_offer(
    endpoint: &str,
    token: Option<&str>,
    sdp: String,
) -> Result<String, VideoError> {
    // Build HTTP request
    let mut request = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(10))
        .build()
        .map_err(|e| VideoError::Whip(e.to_string()))?
        .post(endpoint)
        .header("Content-Type", "application/sdp");

    // Add authentication if token provided
    if let Some(token) = token {
        request = request.header("Authorization", format!("Bearer {}", token));
    }

    // Send offer to WHIP endpoint
    let response = request
        .body(sdp)
        .send()
        .await
        .map_err(|e| VideoError::Whip(e.to_string()))?;

    let status = response.status();
    if !status.is_success() {
        let body = response.text().await.unwrap_or_default();
        if matches!(
            status,
            reqwest::StatusCode::UNAUTHORIZED | reqwest::StatusCode::FORBIDDEN
        ) {
            return Err(VideoError::WhipAuth { status, body });
        }
        return Err(VideoError::Whip(format!(
            "WHIP server rejected offer: {} — {}",
            status, body
        )));
    }

    // Get answer SDP
    response
        .text()
        .await
        .map_err(|e| VideoError::Whip(e.to_string()))
}

fn schedule_disconnect_check(
    webrtcbin: &gst::Element,
    disconnect_grace: std::time::Duration,
    epoch: u64,
    disconnect_epoch: &Arc<AtomicU64>,
    error_posted: &Arc<AtomicBool>,
) {
    let webrtcbin_weak = webrtcbin.downgrade();
    let disconnect_epoch = disconnect_epoch.clone();
    let error_posted = error_posted.clone();
    std::thread::spawn(move || {
        std::thread::sleep(disconnect_grace);
        let Some(webrtcbin) = webrtcbin_weak.upgrade() else {
            return;
        };
        if disconnect_epoch.load(Ordering::SeqCst) != epoch {
            return;
        }
        let peer_state =
            webrtcbin.property::<gst_webrtc::WebRTCPeerConnectionState>("connection-state");
        let ice_state =
            webrtcbin.property::<gst_webrtc::WebRTCICEConnectionState>("ice-connection-state");
        if !is_disconnected(peer_state, ice_state) {
            return;
        }
        if error_posted
            .compare_exchange(false, true, Ordering::SeqCst, Ordering::SeqCst)
            .is_ok()
        {
            warn!(
                "[WHIP] disconnected for {:.1}s (peer={peer_state:?}, ice={ice_state:?}), reconnecting",
                disconnect_grace.as_secs_f64(),
            );
            let _ = webrtcbin.post_message(
                gst::message::Error::builder(gst::LibraryError::Failed, "WHIP disconnected")
                    .src(&webrtcbin)
                    .build(),
            );
        }
    });
}

fn is_disconnected(
    peer_state: gst_webrtc::WebRTCPeerConnectionState,
    ice_state: gst_webrtc::WebRTCICEConnectionState,
) -> bool {
    matches!(
        peer_state,
        gst_webrtc::WebRTCPeerConnectionState::Disconnected
    ) || matches!(
        ice_state,
        gst_webrtc::WebRTCICEConnectionState::Disconnected
    )
}
