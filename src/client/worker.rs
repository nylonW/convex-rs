use std::{
    collections::BTreeMap,
    convert::Infallible,
    future::Future,
    time::Duration,
};

use convex_sync_types::{
    backoff::Backoff,
    ClientMessage,
    UdfPath,
};
use tokio::sync::{
    broadcast,
    mpsc,
    oneshot,
};
use tokio_stream::wrappers::BroadcastStream;

use crate::{
    base_client::{
        AuthTokenFetcher,
        BaseConvexClient,
        OptimisticUpdate,
        SubscriberId,
    },
    client::{
        QueryResults,
        QuerySubscription,
    },
    sync::{
        ProtocolResponse,
        ReconnectProtocolReason,
        ReconnectRequest,
        SyncProtocol,
    },
    value::Value,
    FunctionResult,
};

const INITIAL_BACKOFF: Duration = Duration::from_millis(100);
const MAX_BACKOFF: Duration = Duration::from_secs(15);

pub enum ClientRequest {
    Mutation(
        MutationRequest,
        oneshot::Sender<oneshot::Receiver<FunctionResult>>,
    ),
    Action(
        ActionRequest,
        oneshot::Sender<oneshot::Receiver<FunctionResult>>,
    ),
    Subscribe(
        SubscribeRequest,
        oneshot::Sender<QuerySubscription>,
        mpsc::UnboundedSender<ClientRequest>,
    ),
    Unsubscribe(UnsubscribeRequest),
    Authenticate(Option<AuthTokenFetcher>),
    /// Answered once every server message handled so far has been passed on
    /// to the watchers of query results.
    Sync(oneshot::Sender<()>),
    /// Forces an immediate reconnect (cancelling any backoff delay).
    Reconnect(String),
    /// Pauses the WebSocket connection until [`ClientRequest::Resume`].
    Pause,
    /// Resumes the WebSocket connection after [`ClientRequest::Pause`].
    Resume,
}

enum WorkerInterrupt {
    Failure(ReconnectProtocolReason),
    ForceReconnect(String),
    Pause,
}

pub struct MutationRequest {
    pub udf_path: UdfPath,
    pub args: BTreeMap<String, Value>,
    pub optimistic_update: Option<OptimisticUpdate>,
}

pub struct ActionRequest {
    pub udf_path: UdfPath,
    pub args: BTreeMap<String, Value>,
}

pub struct SubscribeRequest {
    pub udf_path: UdfPath,
    pub args: BTreeMap<String, Value>,
}

#[derive(Debug)]
pub struct UnsubscribeRequest {
    pub subscriber_id: SubscriberId,
}

pub async fn worker<T: SyncProtocol>(
    mut protocol_response_receiver: mpsc::UnboundedReceiver<ProtocolResponse>,
    mut client_request_receiver: mpsc::UnboundedReceiver<ClientRequest>,
    mut watch_sender: broadcast::Sender<QueryResults>,
    mut base_client: BaseConvexClient,
    mut protocol_manager: T,
) -> Infallible {
    let mut backoff = Backoff::new(INITIAL_BACKOFF, MAX_BACKOFF);
    loop {
        let interrupt = loop {
            match _worker_once(
                &mut protocol_response_receiver,
                &mut client_request_receiver,
                &mut watch_sender,
                &mut base_client,
                &mut protocol_manager,
            )
            .await
            {
                Ok(()) => backoff.reset(),
                Err(interrupt) => break interrupt,
            }
        };

        let reason = match interrupt {
            WorkerInterrupt::Pause => {
                pause_until_resumed(
                    &mut protocol_response_receiver,
                    &mut client_request_receiver,
                    &mut watch_sender,
                    &mut base_client,
                    &mut protocol_manager,
                )
                .await;
                backoff.reset();
                continue;
            },
            WorkerInterrupt::ForceReconnect(reason) => {
                backoff.reset();
                reason
            },
            WorkerInterrupt::Failure(e) => {
                let delay = backoff.fail(&mut rand::rng());
                tracing::error!(
                    "Convex Client Worker failed: {e:?}. Backing off for {delay:?} and retrying."
                );
                let wake = sleep_taking_requests(
                    delay,
                    &mut base_client,
                    &mut watch_sender,
                    &mut client_request_receiver,
                )
                .await;
                match wake {
                    SleepWake::Elapsed => e,
                    SleepWake::Reconnect(reason) => {
                        backoff.reset();
                        reason
                    },
                    SleepWake::Pause => {
                        pause_until_resumed(
                            &mut protocol_response_receiver,
                            &mut client_request_receiver,
                            &mut watch_sender,
                            &mut base_client,
                            &mut protocol_manager,
                        )
                        .await;
                        backoff.reset();
                        continue;
                    },
                }
            },
        };

        // Tell the sync protocol to reconnect followed by an immediate resend of
        // ongoing queries/mutations. It's important these happen together to
        // ensure mutation ordering. If an auth token fetcher is stored,
        // resend_ongoing_queries_mutations will refresh the token first.
        protocol_manager
            .reconnect(ReconnectRequest {
                reason,
                max_observed_timestamp: base_client.max_observed_timestamp(),
            })
            .await;
        // Drop responses from the old connection, which would otherwise be
        // applied to the state reset for the new one.
        let reconnect_started = async {
            while let Some(protocol_response) = protocol_response_receiver.recv().await {
                if matches!(protocol_response, ProtocolResponse::ReconnectStarted) {
                    break;
                }
            }
        };
        let paused_while_waiting = wait_taking_requests_or_pause(
            reconnect_started,
            &mut base_client,
            &mut watch_sender,
            &mut client_request_receiver,
        )
        .await;
        if paused_while_waiting {
            pause_until_resumed(
                &mut protocol_response_receiver,
                &mut client_request_receiver,
                &mut watch_sender,
                &mut base_client,
                &mut protocol_manager,
            )
            .await;
            backoff.reset();
            continue;
        }
        if base_client.restart().await {
            // Failed mutations had their optimistic updates undone.
            let _ = watch_sender.send(base_client.latest_results().clone());
        }
        // We'll flush messages from base_client inside the next call to
        // `_worker_once`.
    }
}

enum SleepWake {
    Elapsed,
    Reconnect(String),
    Pause,
}

async fn sleep_taking_requests(
    delay: Duration,
    base_client: &mut BaseConvexClient,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    client_request_receiver: &mut mpsc::UnboundedReceiver<ClientRequest>,
) -> SleepWake {
    let sleep = tokio::time::sleep(delay);
    tokio::pin!(sleep);
    loop {
        tokio::select! {
            _ = &mut sleep => return SleepWake::Elapsed,
            Some(client_request) = client_request_receiver.recv() => {
                match client_request {
                    ClientRequest::Reconnect(reason) => return SleepWake::Reconnect(reason),
                    ClientRequest::Pause => return SleepWake::Pause,
                    ClientRequest::Resume => {},
                    other => handle_client_request(base_client, watch_sender, other).await,
                }
            },
        }
    }
}

async fn wait_taking_requests_or_pause<F: Future>(
    future: F,
    base_client: &mut BaseConvexClient,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    client_request_receiver: &mut mpsc::UnboundedReceiver<ClientRequest>,
) -> bool {
    tokio::pin!(future);
    loop {
        tokio::select! {
            _ = &mut future => return false,
            Some(client_request) = client_request_receiver.recv() => {
                match client_request {
                    ClientRequest::Pause => return true,
                    ClientRequest::Reconnect(_) | ClientRequest::Resume => {},
                    other => handle_client_request(base_client, watch_sender, other).await,
                }
            },
        }
    }
}

async fn pause_until_resumed<T: SyncProtocol>(
    protocol_response_receiver: &mut mpsc::UnboundedReceiver<ProtocolResponse>,
    client_request_receiver: &mut mpsc::UnboundedReceiver<ClientRequest>,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    base_client: &mut BaseConvexClient,
    protocol_manager: &mut T,
) {
    protocol_manager.pause().await;
    loop {
        tokio::select! {
            _ = protocol_response_receiver.recv() => {
                // Discard stale messages from the closing socket while paused.
            },
            Some(client_request) = client_request_receiver.recv() => {
                match client_request {
                    ClientRequest::Resume => break,
                    ClientRequest::Pause | ClientRequest::Reconnect(_) => {},
                    other => handle_client_request(base_client, watch_sender, other).await,
                }
            },
            else => std::future::pending::<()>().await,
        }
    }
    protocol_manager
        .reconnect(ReconnectRequest {
            reason: "Resume".to_string(),
            max_observed_timestamp: base_client.max_observed_timestamp(),
        })
        .await;
    protocol_manager.resume().await;
    let reconnect_started = async {
        while let Some(protocol_response) = protocol_response_receiver.recv().await {
            if matches!(protocol_response, ProtocolResponse::ReconnectStarted) {
                break;
            }
        }
    };
    while_taking_requests(
        reconnect_started,
        base_client,
        watch_sender,
        client_request_receiver,
    )
    .await;
    if base_client.restart().await {
        let _ = watch_sender.send(base_client.latest_results().clone());
    }
}

async fn _worker_once<T: SyncProtocol>(
    protocol_response_receiver: &mut mpsc::UnboundedReceiver<ProtocolResponse>,
    client_request_receiver: &mut mpsc::UnboundedReceiver<ClientRequest>,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    base_client: &mut BaseConvexClient,
    protocol_manager: &mut T,
) -> Result<(), WorkerInterrupt> {
    // If there are any outgoing messages to flush (e.g. from an outer reconnect),
    // do so first.
    communicate(
        base_client,
        protocol_response_receiver,
        client_request_receiver,
        watch_sender,
        protocol_manager,
    )
    .await?;

    tokio::select! {
        Some(protocol_response) = protocol_response_receiver.recv() => {
            handle_protocol_response(base_client, watch_sender, protocol_response)
                .map_err(WorkerInterrupt::Failure)?;
        }
        Some(client_request) = client_request_receiver.recv() => {
            match client_request {
                ClientRequest::Reconnect(reason) => return Err(WorkerInterrupt::ForceReconnect(reason)),
                ClientRequest::Pause => return Err(WorkerInterrupt::Pause),
                ClientRequest::Resume => {},
                other => {
                    handle_client_request(base_client, watch_sender, other).await;
                    communicate(
                        base_client,
                        protocol_response_receiver,
                        client_request_receiver,
                        watch_sender,
                        protocol_manager,
                    )
                    .await?;
                },
            }
        },
        // Both channels are closed, so nothing is left to do. Wait to be
        // aborted, rather than loop without ever waiting.
        else => std::future::pending().await,
    }
    Ok(())
}

/// Apply a request from the client to the base client, and answer it.
///
/// This doesn't send anything to the server. The messages it queues are sent
/// by the next [`communicate`], or after the next reconnect, which resends
/// the query set and the ongoing mutations. So requests can be taken, and
/// optimistic updates shown, while there is no connection. See
/// [`while_taking_requests`].
async fn handle_client_request(
    base_client: &mut BaseConvexClient,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    client_request: ClientRequest,
) {
    match client_request {
        ClientRequest::Subscribe(query, tx, request_sender) => {
            let watch = watch_sender.subscribe();
            let SubscribeRequest { udf_path, args } = query;
            let subscriber_id = base_client.subscribe(udf_path, args);
            let subscription = QuerySubscription {
                subscriber_id,
                request_sender,
                watch: BroadcastStream::new(watch),
                initial: base_client.latest_results().get(&subscriber_id).cloned(),
            };
            let _ = tx.send(subscription);
        },
        ClientRequest::Mutation(mutation, tx) => {
            let MutationRequest {
                udf_path,
                args,
                optimistic_update,
            } = mutation;
            let result_receiver = match optimistic_update {
                Some(optimistic_update) => {
                    let result_receiver = base_client.mutation_with_optimistic_update(
                        udf_path,
                        args,
                        optimistic_update,
                    );
                    // Show the update before the mutation is sent.
                    let _ = watch_sender.send(base_client.latest_results().clone());
                    result_receiver
                },
                None => base_client.mutation(udf_path, args),
            };
            let _ = tx.send(result_receiver);
        },
        ClientRequest::Action(action, tx) => {
            let ActionRequest { udf_path, args } = action;
            let _ = tx.send(base_client.action(udf_path, args));
        },
        ClientRequest::Unsubscribe(unsubscribe) => {
            let UnsubscribeRequest { subscriber_id } = unsubscribe;
            base_client.unsubscribe(subscriber_id);
        },
        ClientRequest::Authenticate(fetcher) => {
            base_client.set_auth_fetcher(fetcher).await;
        },
        ClientRequest::Sync(tx) => {
            let _ = tx.send(());
        },
        ClientRequest::Reconnect(_) | ClientRequest::Pause | ClientRequest::Resume => {},
    }
}

/// Wait for `future`, taking requests from the client in the meantime.
///
/// The worker uses this wherever it waits on the connection, which can take
/// as long as the client is offline. Requests made then would otherwise hang
/// until it's back.
async fn while_taking_requests<F: Future>(
    future: F,
    base_client: &mut BaseConvexClient,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    client_request_receiver: &mut mpsc::UnboundedReceiver<ClientRequest>,
) -> F::Output {
    tokio::pin!(future);
    loop {
        tokio::select! {
            output = &mut future => return output,
            Some(client_request) = client_request_receiver.recv() => {
                handle_client_request(base_client, watch_sender, client_request).await;
            },
        }
    }
}

/// Flush all messages to the protocol while processing server mesages.
async fn communicate<P: SyncProtocol>(
    base_client: &mut BaseConvexClient,
    protocol_response_receiver: &mut mpsc::UnboundedReceiver<ProtocolResponse>,
    client_request_receiver: &mut mpsc::UnboundedReceiver<ClientRequest>,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    protocol: &mut P,
) -> Result<(), WorkerInterrupt> {
    loop {
        // Handle responses that arrived during the last send, so after an
        // error the remaining messages are resent after the reconnect rather
        // than written to a failed connection.
        while let Ok(protocol_response) = protocol_response_receiver.try_recv() {
            handle_protocol_response(base_client, watch_sender, protocol_response)
                .map_err(WorkerInterrupt::Failure)?;
        }
        let Some(modification) = base_client.pop_next_message() else {
            return Ok(());
        };
        let request_id = match &modification {
            ClientMessage::Mutation { request_id, .. }
            | ClientMessage::Action { request_id, .. } => Some(*request_id),
            _ => None,
        };
        // The send never waits on this worker, since responses are forwarded
        // on an unbounded channel. It does wait for the connection, though. A
        // message whose send failed was dropped without being written.
        let send_fut = protocol.send(modification);
        tokio::pin!(send_fut);
        let sent = loop {
            tokio::select! {
                res = &mut send_fut => break res,
                Some(client_request) = client_request_receiver.recv() => {
                    match client_request {
                        ClientRequest::Reconnect(reason) => return Err(WorkerInterrupt::ForceReconnect(reason)),
                        ClientRequest::Pause => return Err(WorkerInterrupt::Pause),
                        ClientRequest::Resume => {},
                        other => handle_client_request(base_client, watch_sender, other).await,
                    }
                },
            }
        };
        if let (Ok(()), Some(request_id)) = (sent, request_id) {
            base_client.mark_request_sent(request_id);
        }
    }
}

fn handle_protocol_response(
    base_client: &mut BaseConvexClient,
    watch_sender: &mut broadcast::Sender<QueryResults>,
    protocol_response: ProtocolResponse,
) -> Result<(), ReconnectProtocolReason> {
    match protocol_response {
        ProtocolResponse::ServerMessage(msg) => {
            if let Some(subscriber_id_to_latest_value) = base_client.receive_message(msg)? {
                // Notify watchers of the new consistent query results at new timestamp
                let _ = watch_sender.send(subscriber_id_to_latest_value);
            }
        },
        ProtocolResponse::Failure => {
            return Err("ProtocolFailure".into());
        },
        ProtocolResponse::ReconnectStarted => {},
    }
    Ok(())
}
