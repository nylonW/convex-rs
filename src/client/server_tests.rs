//! Tests of [`ConvexClient`] against a WebSocket server in the same process,
//! so they exercise the real WebSocket worker along with the client worker.
use std::{
    sync::Arc,
    time::Duration,
};

use anyhow::Context;
use convex_sync_types::{
    AuthenticationToken,
    ClientMessage,
    ErrorPayload,
    LogLinesMessage,
    QueryId,
    QuerySetModification,
    QuerySetVersion,
    StateModification,
    StateVersion,
    Timestamp,
    UdfPath,
};
use futures::{
    SinkExt,
    StreamExt,
};
use maplit::btreemap;
use serde_json::Value as JsonValue;
use tokio::{
    net::{
        TcpListener,
        TcpStream,
    },
    sync::Notify,
    task::JoinHandle,
};
use tokio_tungstenite::{
    accept_async,
    tungstenite::Message,
    WebSocketStream,
};

use crate::{
    sync::ServerMessage,
    ConvexClient,
    FunctionResult,
    Value,
};

const TIMEOUT: Duration = Duration::from_secs(5);

struct FakeServer {
    listener: TcpListener,
}

impl FakeServer {
    async fn start() -> anyhow::Result<Self> {
        Ok(Self {
            listener: TcpListener::bind("127.0.0.1:0").await?,
        })
    }

    fn url(&self) -> anyhow::Result<String> {
        Ok(format!("http://{}", self.listener.local_addr()?))
    }

    /// Waits for the client's next connection.
    async fn accept(&self) -> anyhow::Result<FakeConnection> {
        let (stream, _) = tokio::time::timeout(TIMEOUT, self.listener.accept())
            .await
            .context("the client didn't connect")??;
        stream.set_nodelay(true)?;
        Ok(FakeConnection {
            ws: accept_async(stream).await?,
        })
    }

    /// Whether the client connects again within `duration`.
    async fn connects_within(&self, duration: Duration) -> bool {
        tokio::time::timeout(duration, self.listener.accept())
            .await
            .is_ok()
    }
}

struct FakeConnection {
    ws: WebSocketStream<TcpStream>,
}

impl FakeConnection {
    async fn receive(&mut self) -> anyhow::Result<ClientMessage> {
        loop {
            let message = tokio::time::timeout(TIMEOUT, self.ws.next())
                .await
                .context("the client didn't send a message")?
                .context("the client disconnected")??;
            if let Message::Text(text) = message {
                return serde_json::from_str::<JsonValue>(&text)?.try_into();
            }
        }
    }

    /// Waits for the client to modify its query set, and returns the new
    /// version and the queries it added.
    async fn receive_query_set(&mut self) -> anyhow::Result<(QuerySetVersion, Vec<QueryId>)> {
        loop {
            if let ClientMessage::ModifyQuerySet {
                new_version,
                modifications,
                ..
            } = self.receive().await?
            {
                let added = modifications
                    .into_iter()
                    .filter_map(|modification| match modification {
                        QuerySetModification::Add(query) => Some(query.query_id),
                        QuerySetModification::Remove { .. } => None,
                    })
                    .collect();
                return Ok((new_version, added));
            }
        }
    }

    /// Waits for the client to send a mutation, and returns its request ID.
    async fn receive_mutation(&mut self) -> anyhow::Result<u32> {
        loop {
            if let ClientMessage::Mutation { request_id, .. } = self.receive().await? {
                return Ok(request_id);
            }
        }
    }

    async fn receive_authenticate(&mut self) -> anyhow::Result<AuthenticationToken> {
        loop {
            if let ClientMessage::Authenticate { token, .. } = self.receive().await? {
                return Ok(token);
            }
        }
    }

    async fn send(&mut self, message: ServerMessage) -> anyhow::Result<()> {
        self.ws
            .send(Message::Text(JsonValue::from(message).to_string().into()))
            .await?;
        Ok(())
    }
}

/// A transition from `start` that sets `query_id` to `value`.
fn transition(
    start: StateVersion,
    query_set: QuerySetVersion,
    ts: Timestamp,
    query_id: QueryId,
    value: Value,
) -> (ServerMessage, StateVersion) {
    let end = StateVersion {
        query_set,
        identity: start.identity,
        ts,
    };
    let message = ServerMessage::Transition {
        start_version: start,
        end_version: end,
        modifications: vec![StateModification::QueryUpdated {
            query_id,
            value,
            journal: None,
            log_lines: LogLinesMessage(vec![]),
        }],
        client_clock_skew: None,
        server_ts: None,
    };
    (message, end)
}

fn mutation_response(
    request_id: u32,
    result: Result<Value, ErrorPayload<Value>>,
    ts: Option<Timestamp>,
) -> ServerMessage {
    ServerMessage::MutationResponse {
        request_id,
        result,
        ts,
        log_lines: LogLinesMessage(vec![]),
    }
}

fn list(items: &[&str]) -> Value {
    Value::Array(items.iter().map(|item| Value::from(*item)).collect())
}

/// Performs a mutation in the background, with an optimistic update that
/// appends "b" to the result of `messages:list`.
fn send_message(client: &ConvexClient) -> JoinHandle<anyhow::Result<FunctionResult>> {
    let mut client = client.clone();
    tokio::spawn(async move {
        let path: UdfPath = "messages:list".parse()?;
        client
            .mutation_with_optimistic_update("messages:send", btreemap! {}, move |local_store| {
                let args = btreemap! {};
                let Some(Value::Array(messages)) = local_store.get_query(&path, &args) else {
                    return;
                };
                let mut messages = messages.clone();
                messages.push("b".into());
                local_store.set_query(&path, &args, Some(Value::Array(messages)));
            })
            .await
    })
}

fn auth_error() -> ServerMessage {
    ServerMessage::AuthError {
        error_message: "token expired".into(),
        base_version: None,
        auth_update_attempted: None,
    }
}

fn ts(n: u64) -> anyhow::Result<Timestamp> {
    Timestamp::try_from(n)
}

#[tokio::test]
async fn test_auth_callback_waiting_on_the_connection_doesnt_deadlock() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    // On reconnect, the callback waits until the client has connected again,
    // like a callback waiting for the network to come back.
    let reconnected = Arc::new(Notify::new());
    let callback_reconnected = reconnected.clone();
    client
        .set_auth_callback(Some(Box::new(move |force_refresh| {
            let reconnected = callback_reconnected.clone();
            Box::pin(async move {
                if force_refresh {
                    reconnected.notified().await;
                }
                Ok(AuthenticationToken::User("token".into()))
            })
        })))
        .await;
    let mut connection = server.accept().await?;
    connection.receive_authenticate().await?;

    // The token expires, and more server messages arrive while the client
    // worker backs off before reconnecting.
    connection.send(auth_error()).await?;
    for _ in 0..3 {
        connection.send(ServerMessage::Ping).await?;
    }

    // The WebSocket worker still handles the reconnect.
    let mut connection = server.accept().await?;
    reconnected.notify_one();
    assert_eq!(
        connection.receive_authenticate().await?,
        AuthenticationToken::User("token".into())
    );
    Ok(())
}

#[tokio::test]
async fn test_messages_from_the_previous_connection_are_ignored() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    let mut connection = server.accept().await?;
    let mut subscription =
        tokio::time::timeout(TIMEOUT, client.subscribe("counter:get", btreemap! {})).await??;
    let (query_set, queries) = connection.receive_query_set().await?;
    let (message, version) = transition(
        StateVersion::initial(),
        query_set,
        ts(1)?,
        queries[0],
        1.into(),
    );
    connection.send(message).await?;
    assert_eq!(
        subscription.next().await,
        Some(FunctionResult::Value(1.into()))
    );

    // An auth error makes the client reconnect, but the server sends another
    // transition on the old connection first.
    connection.send(auth_error()).await?;
    let (stale, _) = transition(version, query_set, ts(2)?, queries[0], 2.into());
    connection.send(stale).await?;

    let mut connection = server.accept().await?;
    let (query_set, queries) = connection.receive_query_set().await?;
    let (message, _) = transition(
        StateVersion::initial(),
        query_set,
        ts(3)?,
        queries[0],
        3.into(),
    );
    connection.send(message).await?;
    assert_eq!(
        tokio::time::timeout(TIMEOUT, subscription.next()).await?,
        Some(FunctionResult::Value(3.into()))
    );
    // The stale transition didn't make the client reconnect again.
    assert!(!server.connects_within(Duration::from_secs(1)).await);
    Ok(())
}

#[tokio::test]
async fn test_optimistic_update_shows_until_the_mutation_is_reflected() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    let mut connection = server.accept().await?;
    let mut subscription =
        tokio::time::timeout(TIMEOUT, client.subscribe("messages:list", btreemap! {})).await??;
    let (query_set, queries) = connection.receive_query_set().await?;
    let (message, version) = transition(
        StateVersion::initial(),
        query_set,
        ts(1)?,
        queries[0],
        list(&["a"]),
    );
    connection.send(message).await?;
    assert_eq!(
        tokio::time::timeout(TIMEOUT, subscription.next()).await?,
        Some(FunctionResult::Value(list(&["a"])))
    );

    // The update shows without anything from the server.
    let mutation = send_message(&client);
    assert_eq!(
        tokio::time::timeout(TIMEOUT, subscription.next()).await?,
        Some(FunctionResult::Value(list(&["a", "b"])))
    );
    let request_id = connection.receive_mutation().await?;

    // The mutation commits. Once the query results reflect it, they replace
    // the update, and the mutation completes.
    connection
        .send(mutation_response(request_id, Ok(Value::Null), Some(ts(2)?)))
        .await?;
    let (message, _) = transition(version, query_set, ts(2)?, queries[0], list(&["a", "b"]));
    connection.send(message).await?;
    assert_eq!(
        tokio::time::timeout(TIMEOUT, mutation).await???,
        FunctionResult::Value(Value::Null)
    );
    assert_eq!(
        tokio::time::timeout(TIMEOUT, subscription.next()).await?,
        Some(FunctionResult::Value(list(&["a", "b"])))
    );

    Ok(())
}

#[tokio::test]
async fn test_optimistic_update_is_undone_when_the_mutation_fails() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    let mut connection = server.accept().await?;
    let mut subscription =
        tokio::time::timeout(TIMEOUT, client.subscribe("messages:list", btreemap! {})).await??;
    let (query_set, queries) = connection.receive_query_set().await?;
    let (message, _) = transition(
        StateVersion::initial(),
        query_set,
        ts(1)?,
        queries[0],
        list(&["a"]),
    );
    connection.send(message).await?;
    assert_eq!(
        tokio::time::timeout(TIMEOUT, subscription.next()).await?,
        Some(FunctionResult::Value(list(&["a"])))
    );

    let mutation = send_message(&client);
    assert_eq!(
        tokio::time::timeout(TIMEOUT, subscription.next()).await?,
        Some(FunctionResult::Value(list(&["a", "b"])))
    );
    let request_id = connection.receive_mutation().await?;

    let error = ErrorPayload::Message("the mutation threw".into());
    connection
        .send(mutation_response(request_id, Err(error), None))
        .await?;
    assert_eq!(
        tokio::time::timeout(TIMEOUT, subscription.next()).await?,
        Some(FunctionResult::Value(list(&["a"])))
    );
    assert_eq!(
        tokio::time::timeout(TIMEOUT, mutation).await???,
        FunctionResult::ErrorMessage("the mutation threw".into())
    );
    Ok(())
}

#[tokio::test]
async fn test_requests_are_taken_while_disconnected() -> anyhow::Result<()> {
    // Nothing listens on the server's address yet.
    let server = FakeServer::start().await?;
    let address = server.listener.local_addr()?;
    let url = server.url()?;
    drop(server);
    let mut client = ConvexClient::new(&url).await?;
    // Let the client fail to connect a few times.
    tokio::time::sleep(Duration::from_millis(500)).await;

    // Subscribing doesn't wait for the connection, and neither does the
    // optimistic update of a mutation.
    let mut subscription =
        tokio::time::timeout(TIMEOUT, client.subscribe("messages:list", btreemap! {})).await??;
    let path: UdfPath = "messages:list".parse()?;
    let mut mutation_client = client.clone();
    let mutation = tokio::spawn(async move {
        mutation_client
            .mutation_with_optimistic_update("messages:send", btreemap! {}, move |local_store| {
                local_store.set_query(&path, &btreemap! {}, Some(list(&["b"])));
            })
            .await
    });
    assert_eq!(
        tokio::time::timeout(TIMEOUT, subscription.next()).await?,
        Some(FunctionResult::Value(list(&["b"])))
    );

    // Once the server is reachable, the client sends both.
    let server = FakeServer {
        listener: TcpListener::bind(address).await?,
    };
    let mut connection = tokio::time::timeout(Duration::from_secs(30), server.accept()).await??;
    // The client may have reconnected before the subscription was made, in
    // which case it first sends a query set without the query.
    let (query_set, queries) = loop {
        let (query_set, queries) = connection.receive_query_set().await?;
        if !queries.is_empty() {
            break (query_set, queries);
        }
    };
    let request_id = connection.receive_mutation().await?;
    connection
        .send(mutation_response(request_id, Ok(Value::Null), Some(ts(1)?)))
        .await?;
    let (message, _) = transition(
        StateVersion::initial(),
        query_set,
        ts(1)?,
        queries[0],
        list(&["b"]),
    );
    connection.send(message).await?;
    assert_eq!(
        tokio::time::timeout(TIMEOUT, mutation).await???,
        FunctionResult::Value(Value::Null)
    );
    Ok(())
}

#[tokio::test]
async fn test_requests_are_taken_long_after_the_connection_was_lost() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let url = server.url()?;
    drop(server);
    let mut client = ConvexClient::new(&url).await?;
    // By now the client waits seconds between its attempts to connect.
    tokio::time::sleep(Duration::from_secs(4)).await;

    for _ in 0..20 {
        let mut subscription = tokio::time::timeout(
            Duration::from_millis(250),
            client.subscribe("messages:list", btreemap! {}),
        )
        .await??;
        let path: UdfPath = "messages:list".parse()?;
        let mut mutation_client = client.clone();
        tokio::spawn(async move {
            mutation_client
                .mutation_with_optimistic_update(
                    "messages:send",
                    btreemap! {},
                    move |local_store| {
                        local_store.set_query(&path, &btreemap! {}, Some(list(&["b"])));
                    },
                )
                .await
        });
        assert_eq!(
            tokio::time::timeout(Duration::from_millis(250), subscription.next()).await?,
            Some(FunctionResult::Value(list(&["b"])))
        );
        tokio::time::sleep(Duration::from_millis(200)).await;
    }
    Ok(())
}

// On several threads, so the mutation's task can run while the client worker
// is still handling the transition.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn test_mutation_completes_after_subscriptions_got_its_result() -> anyhow::Result<()> {
    let server = FakeServer::start().await?;
    let mut client = ConvexClient::new(&server.url()?).await?;
    let mut connection = server.accept().await?;
    let subscription =
        tokio::time::timeout(TIMEOUT, client.subscribe("messages:list", btreemap! {})).await??;
    let mut query_results = client.watch_all();
    let (query_set, queries) = connection.receive_query_set().await?;
    let mut version = StateVersion::initial();

    for timestamp in 1..=300u64 {
        let mut mutation_client = client.clone();
        let mutation = tokio::spawn(async move {
            mutation_client
                .mutation("messages:send", btreemap! {})
                .await
        });
        let request_id = connection.receive_mutation().await?;
        connection
            .send(mutation_response(
                request_id,
                Ok(Value::Null),
                Some(ts(timestamp)?),
            ))
            .await?;
        let value = Value::from(timestamp as i64);
        let (message, end) = transition(
            version,
            query_set,
            ts(timestamp)?,
            queries[0],
            value.clone(),
        );
        version = end;
        connection.send(message).await?;
        tokio::time::timeout(TIMEOUT, mutation).await???;

        // The results that reflect the mutation are waiting already.
        let results = futures::FutureExt::now_or_never(query_results.next())
            .flatten()
            .context("the query results weren't sent yet")?;
        assert_eq!(
            results.get(subscription.id()),
            Some(&FunctionResult::Value(value))
        );
    }
    Ok(())
}

#[test]
fn test_dropping_the_client_while_disconnected_stops_its_tasks() -> anyhow::Result<()> {
    let runtime = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(2)
        .enable_all()
        .build()?;
    let alive_tasks = runtime.block_on(async {
        // Nothing listens on the server's address, so the client keeps
        // failing to connect.
        let server = FakeServer::start().await?;
        let url = server.url()?;
        drop(server);
        let client = ConvexClient::new(&url).await?;
        tokio::time::sleep(Duration::from_millis(300)).await;
        drop(client);

        let metrics = tokio::runtime::Handle::current().metrics();
        for _ in 0..100 {
            if metrics.num_alive_tasks() == 0 {
                break;
            }
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
        anyhow::Ok(metrics.num_alive_tasks())
    })?;
    // A task that's still alive is one that can't be stopped, so don't wait
    // for it.
    runtime.shutdown_background();
    assert_eq!(alive_tasks, 0);
    Ok(())
}
