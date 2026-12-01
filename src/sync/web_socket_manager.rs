use std::{
    convert::Infallible,
    time::Duration,
};

use anyhow::Context;
use async_trait::async_trait;
use convex_sync_types::{
    backoff::Backoff,
    headers::{
        DEPRECATION_MSG_HEADER_NAME,
        DEPRECATION_STATE_HEADER_NAME,
    },
    ClientMessage,
    SessionId,
    Timestamp,
};
use futures::{
    select_biased,
    stream::Fuse,
    FutureExt,
    SinkExt,
    StreamExt,
};
use tokio::{
    net::TcpStream,
    sync::{
        mpsc,
        oneshot,
    },
    task::JoinHandle,
    time::{
        Instant,
        Interval,
    },
};
use tokio_stream::wrappers::UnboundedReceiverStream;
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{
        self,
        client::IntoClientRequest,
        http::HeaderMap,
        protocol::Message,
    },
    MaybeTlsStream,
    WebSocketStream,
};
use url::Url;
use uuid::Uuid;

use super::{
    ConnectionStatus,
    WebSocketState,
};
use crate::sync::{
    ProtocolResponse,
    ReconnectRequest,
    ServerMessage,
    SyncProtocol,
};

const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(15);
type WsStream = WebSocketStream<MaybeTlsStream<TcpStream>>;

#[derive(Debug)]
enum WebSocketRequest {
    SendMessage(ClientMessage, oneshot::Sender<()>),
    Reconnect(ReconnectRequest),
    Pause,
    Resume,
}

enum WorkExit {
    Reconnect(ReconnectRequest),
    Paused,
}

struct WebSocketInternal {
    ws_stream: WsStream,
    last_server_response: Instant,
}
struct WebSocketWorker {
    ws_url: Url,
    on_response: mpsc::UnboundedSender<ProtocolResponse>,
    on_state_change: Option<mpsc::Sender<WebSocketState>>,
    on_connection_status: Option<mpsc::Sender<ConnectionStatus>>,
    internal_receiver: Fuse<UnboundedReceiverStream<WebSocketRequest>>,
    ping_ticker: Interval,
    connection_count: u32,
    connection_retries: u32,
    has_ever_connected: bool,
    is_paused: bool,
    backoff: Backoff,
    session_id: SessionId,
}

pub struct WebSocketManager {
    internal_sender: mpsc::UnboundedSender<WebSocketRequest>,
    worker_handle: JoinHandle<Infallible>,
}
impl Drop for WebSocketManager {
    fn drop(&mut self) {
        self.worker_handle.abort()
    }
}

#[async_trait]
impl SyncProtocol for WebSocketManager {
    async fn open(
        ws_url: Url,
        on_response: mpsc::UnboundedSender<ProtocolResponse>,
        on_state_change: Option<mpsc::Sender<WebSocketState>>,
        on_connection_status: Option<mpsc::Sender<ConnectionStatus>>,
        client_id: &str,
    ) -> anyhow::Result<Self> {
        let (internal_sender, internal_receiver) = mpsc::unbounded_channel();
        let worker_handle = tokio::spawn(WebSocketWorker::run(
            ws_url,
            on_response,
            on_state_change,
            on_connection_status,
            internal_receiver,
            client_id.to_string(),
        ));

        Ok(WebSocketManager {
            internal_sender,
            worker_handle,
        })
    }

    async fn send(&mut self, message: ClientMessage) -> anyhow::Result<()> {
        let (tx, rx) = oneshot::channel();
        self.internal_sender
            .send(WebSocketRequest::SendMessage(message, tx))?;
        rx.await?;
        Ok(())
    }

    async fn reconnect(&mut self, request: ReconnectRequest) {
        let _ = self
            .internal_sender
            .send(WebSocketRequest::Reconnect(request));
    }

    async fn pause(&mut self) {
        let _ = self.internal_sender.send(WebSocketRequest::Pause);
    }

    async fn resume(&mut self) {
        let _ = self.internal_sender.send(WebSocketRequest::Resume);
    }
}

impl WebSocketWorker {
    /// How often heartbeat pings are sent.
    const HEARTBEAT_INTERVAL: Duration = Duration::from_secs(5);
    /// How long before lack of server response causes a timeout.
    const SERVER_INACTIVITY_THRESHOLD: Duration = Duration::from_secs(30);

    fn notify_status(&self, is_connected: bool) {
        if let Some(state_change_sender) = &self.on_state_change {
            let state = if is_connected {
                WebSocketState::Connected
            } else {
                WebSocketState::Connecting
            };
            let _ = state_change_sender.try_send(state);
        }
        if let Some(status_sender) = &self.on_connection_status {
            let _ = status_sender.try_send(ConnectionStatus {
                is_connected,
                connection_retries: self.connection_retries,
                has_ever_connected: self.has_ever_connected,
                is_paused: self.is_paused,
            });
        }
    }

    async fn wait_until_resumed(&mut self) -> Option<ReconnectRequest> {
        self.is_paused = true;
        self.notify_status(false);
        let mut pending_reconnect: Option<ReconnectRequest> = None;
        loop {
            let Some(request) = self.internal_receiver.next().await else {
                return std::future::pending().await;
            };
            match request {
                WebSocketRequest::Resume => {
                    self.is_paused = false;
                    self.backoff.reset();
                    self.notify_status(false);
                    return pending_reconnect;
                },
                WebSocketRequest::Reconnect(req) => {
                    pending_reconnect = Some(req);
                },
                WebSocketRequest::SendMessage(_, tx) => {
                    let _ = tx.send(());
                },
                WebSocketRequest::Pause => {},
            }
        }
    }

    async fn run(
        ws_url: Url,
        on_response: mpsc::UnboundedSender<ProtocolResponse>,
        on_state_change: Option<mpsc::Sender<WebSocketState>>,
        on_connection_status: Option<mpsc::Sender<ConnectionStatus>>,
        internal_receiver: mpsc::UnboundedReceiver<WebSocketRequest>,
        client_id: String,
    ) -> Infallible {
        let ping_ticker = tokio::time::interval(Self::HEARTBEAT_INTERVAL);
        let backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);

        let mut worker = Self {
            ws_url,
            on_response,
            on_state_change,
            on_connection_status,
            internal_receiver: UnboundedReceiverStream::new(internal_receiver).fuse(),
            ping_ticker,
            connection_count: 0,
            connection_retries: 0,
            has_ever_connected: false,
            is_paused: false,
            backoff,
            // N.B.: session ID is shared across reconnects, which lets the server identify retried
            // mutations and deduplicate them
            session_id: SessionId::new(Uuid::new_v4()),
        };

        let mut last_close_reason = "InitialConnect".to_string();
        let mut max_observed_timestamp = None;
        let mut pending_sends: Vec<(ClientMessage, oneshot::Sender<()>)> = Vec::new();
        worker.notify_status(false);
        loop {
            let exit_result = worker
                .work(
                    last_close_reason.clone(),
                    max_observed_timestamp,
                    &client_id,
                    &mut pending_sends,
                )
                .await;

            let e = match exit_result {
                Ok(WorkExit::Reconnect(reconnect)) => {
                    // WS worker exited cleanly because it got a request to reconnect
                    tracing::debug!("Reconnecting websocket due to {}", reconnect.reason);
                    worker.backoff.reset();
                    worker.notify_status(false);
                    pending_sends.clear();
                    last_close_reason = reconnect.reason;
                    max_observed_timestamp = reconnect.max_observed_timestamp;
                    let _ = worker.on_response.send(ProtocolResponse::ReconnectStarted);
                    continue;
                },
                Ok(WorkExit::Paused) => {
                    tracing::debug!("Pausing websocket");
                    pending_sends.clear();
                    if let Some(reconnect) = worker.wait_until_resumed().await {
                        last_close_reason = reconnect.reason;
                        max_observed_timestamp = reconnect.max_observed_timestamp;
                        let _ = worker.on_response.send(ProtocolResponse::ReconnectStarted);
                    } else {
                        last_close_reason = "Resume".to_string();
                    }
                    continue;
                },
                Err(e) => e,
            };
            pending_sends.clear();
            worker.connection_count += 1;
            worker.connection_retries = worker.connection_retries.saturating_add(1);
            worker.notify_status(false);
            last_close_reason = e.to_string();
            let delay = worker.backoff.fail(&mut rand::rng());
            tracing::error!(
                "Convex WebSocketWorker failed: {e:?}. Backing off for {delay:?} and retrying."
            );

            // Tell the worker that we've failed so it can coordinate the reconnect.
            // The worker will send a Reconnect message and the new query set all together.
            // Drain the input request queue until we get that reconnect message - which
            // will be followed by the refreshed query set.
            let _ = worker.on_response.send(ProtocolResponse::Failure);
            tracing::debug!("Waiting for base client to acknowledge reconnect");
            let mut paused_during_wait = false;
            loop {
                let Some(request) = worker.internal_receiver.next().await else {
                    // The manager was dropped, which aborts this task. Wait
                    // for that here, since a loop that never waits can't be
                    // aborted and would keep a thread busy forever.
                    return std::future::pending().await;
                };
                match request {
                    WebSocketRequest::Reconnect(reconnect) => {
                        max_observed_timestamp = reconnect.max_observed_timestamp;
                        last_close_reason = reconnect.reason;
                        let _ = worker.on_response.send(ProtocolResponse::ReconnectStarted);
                        break;
                    },
                    WebSocketRequest::Pause => {
                        paused_during_wait = true;
                        break;
                    },
                    WebSocketRequest::SendMessage(_, _) => {
                        // Drop old-connection sends without acknowledging so
                        // `protocol.send()` returns Err cleanly.
                    },
                    WebSocketRequest::Resume => {},
                }
            }
            if paused_during_wait {
                if let Some(reconnect) = worker.wait_until_resumed().await {
                    last_close_reason = reconnect.reason;
                    max_observed_timestamp = reconnect.max_observed_timestamp;
                    let _ = worker.on_response.send(ProtocolResponse::ReconnectStarted);
                }
                continue;
            }
            tracing::debug!(
                "Base client acknowledged reconnect. Sleeping {delay:?} and reconnecting"
            );
            // Allow an explicit Reconnect or Pause to interrupt the backoff sleep immediately,
            // while buffering any post-ReconnectStarted SendMessages for the new connection.
            let sleep = tokio::time::sleep(delay);
            tokio::pin!(sleep);
            loop {
                tokio::select! {
                    _ = &mut sleep => break,
                    req = worker.internal_receiver.next() => {
                        let Some(req) = req else {
                            return std::future::pending().await;
                        };
                        match req {
                            WebSocketRequest::Reconnect(reconnect) => {
                                worker.backoff.reset();
                                pending_sends.clear();
                                last_close_reason = reconnect.reason;
                                max_observed_timestamp = reconnect.max_observed_timestamp;
                                let _ = worker.on_response.send(ProtocolResponse::ReconnectStarted);
                                break;
                            },
                            WebSocketRequest::Pause => {
                                pending_sends.clear();
                                if let Some(reconnect) = worker.wait_until_resumed().await {
                                    last_close_reason = reconnect.reason;
                                    max_observed_timestamp = reconnect.max_observed_timestamp;
                                    let _ = worker.on_response.send(ProtocolResponse::ReconnectStarted);
                                }
                                break;
                            },
                            WebSocketRequest::Resume => {
                                worker.backoff.reset();
                                break;
                            },
                            WebSocketRequest::SendMessage(message, tx) => {
                                pending_sends.push((message, tx));
                            },
                        }
                    }
                }
            }
            tracing::debug!("Reconnecting");
        }
    }

    async fn work(
        &mut self,
        last_close_reason: String,
        max_seen_transition: Option<Timestamp>,
        client_id: &str,
        pending_sends: &mut Vec<(ClientMessage, oneshot::Sender<()>)>,
    ) -> anyhow::Result<WorkExit> {
        let verb = if self.connection_count == 0 {
            "connect"
        } else {
            "reconnect"
        };
        tracing::debug!("trying to {verb} to {}", self.ws_url);

        // Allow Pause/Reconnect to cancel an in-progress handshake cleanly,
        // while preserving any SendMessage queued while connecting.
        let mut internal = {
            let connect_fut = WebSocketInternal::new(
                self.ws_url.clone(),
                self.session_id,
                self.connection_count,
                last_close_reason,
                max_seen_transition,
                client_id,
            );
            tokio::pin!(connect_fut);
            loop {
                tokio::select! {
                    res = &mut connect_fut => break res?,
                    req = self.internal_receiver.next() => {
                        let Some(req) = req else {
                            return std::future::pending().await;
                        };
                        match req {
                            WebSocketRequest::Pause => return Ok(WorkExit::Paused),
                            WebSocketRequest::Reconnect(reason) => return Ok(WorkExit::Reconnect(reason)),
                            WebSocketRequest::Resume => {},
                            WebSocketRequest::SendMessage(message, tx) => {
                                pending_sends.push((message, tx));
                            },
                        }
                    }
                }
            }
        };

        tracing::debug!("completed websocket {verb} to {}", self.ws_url);
        self.has_ever_connected = true;
        self.connection_retries = 0;
        self.notify_status(true);

        for (message, sender) in std::mem::take(pending_sends) {
            tracing::debug!("Sending {message:?}");
            let msg = Message::Text(
                serde_json::Value::try_from(message)
                    .context("JsonSerializeError")?
                    .to_string()
                    .into(),
            );
            let result = internal.send_worker(msg).await;
            let _ = sender.send(());
            result?;
        }

        loop {
            select_biased! {
                _ = self.ping_ticker.tick().fuse() => {
                    let now = Instant::now();
                    if now - internal.last_server_response > Self::SERVER_INACTIVITY_THRESHOLD {
                        anyhow::bail!("InactiveServer");
                    }
                },
                server_msg = internal.ws_stream.select_next_some() => {
                    internal.last_server_response = Instant::now();

                    match server_msg.context("WebsocketConnectionError")? {
                        Message::Close(close_frame) => {
                            let close_frame = close_frame.context("CloseMessageWithoutFrame")?;
                            tracing::debug!("Close frame {close_frame}");
                            anyhow::bail!("{}", close_frame.reason);
                        },
                        Message::Text(t) => {
                            let json: serde_json::Value = serde_json::from_str(&t).context("JsonDeserializeError")?;
                            let server_message = json.try_into()?;
                            match server_message {
                                ServerMessage::Ping => tracing::trace!("received message {server_message:?}"),
                                _ => tracing::trace!("received message {server_message:?}"),
                            };

                            let resp = ProtocolResponse::ServerMessage(server_message);
                            let _ = self.on_response.send(resp);

                            // TODO: Similar to JS, we should ideally only reset backoff if we get
                            // the client gets into a correct state, where we have Connected and
                            // received a response to our pending Queries and Mutations.
                            self.backoff.reset();
                        },
                        Message::Ping(_) => {
                            tracing::trace!("received Ping");
                        }
                        server_msg => {
                            tracing::debug!("received unknown message {server_msg:?}");
                        },
                    }
                },
                request = self.internal_receiver.select_next_some() => {
                    match request {
                        WebSocketRequest::SendMessage(message, sender) => {
                            tracing::debug!("Sending {message:?}");
                            let msg = Message::Text(serde_json::Value::try_from(message).context("JsonSerializeError")?.to_string().into());
                            let result = internal.send_worker(msg.clone()).await;
                            // Acknowledge failed writes too, since part of the
                            // message may have reached the server.
                            let _ = sender.send(());
                            result?;
                        },
                        WebSocketRequest::Reconnect(reason) => return Ok(WorkExit::Reconnect(reason)),
                        WebSocketRequest::Pause => return Ok(WorkExit::Paused),
                        WebSocketRequest::Resume => {},
                    };
                }
            };
        }
    }
}

fn deprecation_message(headers: &HeaderMap) -> Option<String> {
    let dep_state = headers.get(DEPRECATION_STATE_HEADER_NAME)?.to_str().ok()?;
    let msg = headers.get(DEPRECATION_MSG_HEADER_NAME)?.to_str().ok()?;
    Some(format!("{dep_state}: {msg}"))
}

impl WebSocketInternal {
    async fn new(
        ws_url: Url,
        session_id: SessionId,
        connection_count: u32,
        last_close_reason: String,
        max_observed_timestamp: Option<Timestamp>,
        client_id: &str,
    ) -> anyhow::Result<WebSocketInternal> {
        let mut request = (&ws_url).into_client_request().context("Bad WS Url")?;
        request.headers_mut().insert(
            "Convex-Client",
            client_id.try_into().context("Bad client id")?,
        );
        // Without Nagle's algorithm, like browsers do for WebSockets. With it,
        // a message sent right after another one waits for the server to
        // acknowledge the first, which can take tens of milliseconds.
        let disable_nagle = true;
        let (ws_stream, response) = connect_async_with_config(request, None, disable_nagle)
            .await
            .map_err(|e| {
                if let tungstenite::Error::Http(ref response) = e {
                    let body = response
                        .body()
                        .as_deref()
                        .map(String::from_utf8_lossy)
                        .unwrap_or_default();
                    return anyhow::anyhow!("Connection to {ws_url} failed: {e}: {body}");
                }
                anyhow::anyhow!("Connection to {ws_url} failed: {e}")
            })?;

        if let Some(msg) = deprecation_message(response.headers()) {
            tracing::warn!("{msg}");
        }

        let last_server_response = Instant::now();
        let mut internal = WebSocketInternal {
            ws_stream,
            last_server_response,
        };

        // Send an initial connect message on the new websocket
        let message = ClientMessage::Connect {
            session_id,
            connection_count,
            last_close_reason,
            max_observed_timestamp,
            client_ts: Some(0),
        };
        let msg = Message::Text(
            serde_json::Value::try_from(message)
                .context("JSONSerializationErrorOnConnect")?
                .to_string()
                .into(),
        );
        internal.send_worker(msg).await?;

        Ok(internal)
    }

    async fn send_worker(&mut self, message: Message) -> anyhow::Result<()> {
        self.ws_stream
            .send(message)
            .await
            .context("WebsocketClosedOnSend")
    }
}
