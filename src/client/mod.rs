use std::{
    collections::BTreeMap,
    convert::Infallible,
    future::Future,
    pin::Pin,
    sync::Arc,
};

use convex_sync_types::{
    AuthenticationToken,
    UdfPath,
    UserIdentityAttributes,
};
#[cfg(doc)]
use futures::Stream;
use futures::StreamExt;
use tokio::{
    sync::{
        broadcast,
        mpsc,
        oneshot,
    },
    task::JoinHandle,
};
use tokio_stream::wrappers::BroadcastStream;
use url::Url;

pub use crate::base_client::AuthTokenFetcher;
#[cfg(doc)]
use crate::SubscriberId;
use crate::{
    base_client::{
        BaseConvexClient,
        OptimisticLocalStore,
        OptimisticUpdate,
        QueryResults,
    },
    client::{
        subscription::{
            QuerySetSubscription,
            QuerySubscription,
        },
        worker::{
            worker,
            ActionRequest,
            ClientRequest,
            MutationRequest,
            SubscribeRequest,
        },
    },
    sync::{
        web_socket_manager::WebSocketManager,
        ConnectionStatus,
        SyncProtocol,
        WebSocketState,
    },
    value::Value,
    FunctionResult,
};

#[cfg(test)]
mod server_tests;
pub mod subscription;
mod worker;

const VERSION: Option<&str> = option_env!("CARGO_PKG_VERSION");

/// An asynchronous client to interact with a specific project to perform
/// mutations and manage query subscriptions using [`tokio`].
///
/// The Convex client requires a deployment url,
/// which can be found in the [dashboard](https://dashboard.convex.dev/) settings tab.
///
/// ```no_run
/// use convex::ConvexClient;
/// use futures::StreamExt;
///
/// #[tokio::main]
/// async fn main() -> anyhow::Result<()> {
///     let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
///     let mut sub = client.subscribe("listMessages", maplit::btreemap!{}).await?;
///     while let Some(result) = sub.next().await {
///         println!("{result:?}");
///     }
///     Ok(())
/// }
/// ```
///
/// The [`ConvexClient`] internally holds a connection and a [`tokio`]
/// background task to manage it. It is advised that you create one and
/// **reuse** it. You can safely clone with [`ConvexClient::clone()`] to share
/// the connection and outstanding subscriptions.
///
/// ## Examples
/// For example code, please refer to the examples directory.
pub struct ConvexClient {
    listen_handle: Option<Arc<JoinHandle<Infallible>>>,
    request_sender: mpsc::UnboundedSender<ClientRequest>,
    watch_receiver: broadcast::Receiver<QueryResults>,
}

/// Clone the [`ConvexClient`], sharing the connection and outstanding
/// subscriptions.
impl Clone for ConvexClient {
    fn clone(&self) -> Self {
        Self {
            listen_handle: self.listen_handle.clone(),
            request_sender: self.request_sender.clone(),
            watch_receiver: self.watch_receiver.resubscribe(),
        }
    }
}

/// Drop the [`ConvexClient`]. When the final reference to the [`ConvexClient`]
/// is dropped, the connection is cleaned up.
impl Drop for ConvexClient {
    fn drop(&mut self) {
        if let Ok(j_handle) = Arc::try_unwrap(
            self.listen_handle
                .take()
                .expect("INTERNAL BUG: listen handle should never be none"),
        ) {
            j_handle.abort()
        }
    }
}

impl ConvexClient {
    /// Constructs a new client for communicating with `deployment_url`.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn new(deployment_url: &str) -> anyhow::Result<Self> {
        ConvexClient::new_from_builder(ConvexClientBuilder::new(deployment_url)).await
    }

    #[doc(hidden)]
    pub async fn new_from_builder(builder: ConvexClientBuilder) -> anyhow::Result<Self> {
        let client_id = builder
            .client_id
            .unwrap_or_else(|| format!("rust-{}", VERSION.unwrap_or("unknown")));
        let ws_url = deployment_to_ws_url(builder.deployment_url.as_str().try_into()?)?;

        // Channels for the `listen` background thread
        let (response_sender, response_receiver) = mpsc::unbounded_channel();
        let (request_sender, request_receiver) = mpsc::unbounded_channel();

        // Listener for when each transaction completes
        let (watch_sender, watch_receiver) = broadcast::channel(1);

        let base_client = BaseConvexClient::new();

        let protocol = WebSocketManager::open(
            ws_url,
            response_sender,
            builder.on_state_change,
            builder.on_connection_status,
            client_id.as_str(),
        )
        .await?;

        let listen_handle = tokio::spawn(worker(
            response_receiver,
            request_receiver,
            watch_sender,
            base_client,
            protocol,
        ));
        let client = ConvexClient {
            listen_handle: Some(Arc::new(listen_handle)),
            request_sender,
            watch_receiver,
        };
        Ok(client)
    }

    /// Subscribe to the results of query `name` called with `args`.
    ///
    /// Returns a [`QuerySubscription`] which implements [`Stream`]<
    /// [`FunctionResult`]>. A new value appears on the stream each
    /// time the query function produces a new result.
    ///
    /// The subscription is automatically unsubscribed when it is dropped.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let mut sub = client.subscribe("listMessages", maplit::btreemap!{}).await?;
    /// while let Some(result) = sub.next().await {
    ///     println!("{result:?}");
    /// }
    /// # Ok(())
    /// # }
    pub async fn subscribe(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<QuerySubscription> {
        let (tx, rx) = oneshot::channel();

        let udf_path = name.parse()?;
        let request = SubscribeRequest { udf_path, args };

        self.request_sender.send(ClientRequest::Subscribe(
            request,
            tx,
            self.request_sender.clone(),
        ))?;

        let res = rx.await?;
        Ok(res)
    }

    /// Make a oneshot request to a query `name` with `args`.
    ///
    /// Returns a [`FunctionResult`] representing the result of the query.
    ///
    /// This method is syntactic sugar for waiting for a single result on
    /// a subscription.
    /// It is equivalent to `client.subscribe(name,
    /// args).await?.next().unwrap()`
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let result = client.query("listMessages", maplit::btreemap!{}).await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn query(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<FunctionResult> {
        Ok(self
            .subscribe(name, args)
            .await?
            .next()
            .await
            .expect("INTERNAL BUG: Convex Client dropped prematurely."))
    }

    /// Perform a mutation `name` with `args` and return a future
    /// containing the return value of the mutation once it completes.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let result = client.mutation("sendMessage", maplit::btreemap!{
    ///     "body".into() => "Let it be.".into(),
    ///     "author".into() => "The Beatles".into(),
    /// }).await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn mutation(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<FunctionResult> {
        self.send_mutation(name, args, None).await
    }

    /// Perform a mutation `name` with `args`, and apply `optimistic_update`
    /// to the local query results until the mutation completes.
    ///
    /// The update shows the expected outcome of the mutation right away,
    /// without waiting for the server. Subscriptions see it as soon as the
    /// mutation is requested. Once the mutation succeeds, the update is
    /// replaced by the query results from the server that reflect the
    /// mutation's write, in a single step. If the mutation fails, the update
    /// is undone.
    ///
    /// The update runs again each time the server sends new query results
    /// while the mutation is in flight. So it must give the same outcome every
    /// time it runs on the same results, and it must not panic.
    ///
    /// ```no_run
    /// # use convex::{ConvexClient, UdfPath, Value};
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let list_messages: UdfPath = "listMessages".parse()?;
    /// let result = client.mutation_with_optimistic_update(
    ///     "sendMessage",
    ///     maplit::btreemap!{ "body".into() => "Let it be.".into() },
    ///     move |local_store| {
    ///         let no_args = maplit::btreemap!{};
    ///         let Some(Value::Array(messages)) = local_store.get_query(&list_messages, &no_args)
    ///         else {
    ///             return;
    ///         };
    ///         let mut messages = messages.clone();
    ///         messages.push("Let it be.".into());
    ///         local_store.set_query(&list_messages, &no_args, Some(Value::Array(messages)));
    ///     },
    /// ).await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn mutation_with_optimistic_update(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
        optimistic_update: impl Fn(&mut OptimisticLocalStore<'_>) + Send + Sync + 'static,
    ) -> anyhow::Result<FunctionResult> {
        self.send_mutation(name, args, Some(Box::new(optimistic_update)))
            .await
    }

    async fn send_mutation(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
        optimistic_update: Option<OptimisticUpdate>,
    ) -> anyhow::Result<FunctionResult> {
        let (tx, rx) = oneshot::channel();

        let udf_path: UdfPath = name.parse()?;
        let request = MutationRequest {
            udf_path,
            args,
            optimistic_update,
        };

        self.request_sender
            .send(ClientRequest::Mutation(request, tx))?;

        let res = rx.await?;
        let result = res.await?;
        // The worker completes the mutation just before it sends the query
        // results that reflect it to subscriptions. Wait for that, so the
        // caller finds them there.
        let (tx, rx) = oneshot::channel();
        self.request_sender.send(ClientRequest::Sync(tx))?;
        rx.await?;
        Ok(result)
    }

    /// Perform an action `name` with `args` and return a future
    /// containing the return value of the action once it completes.
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let result = client.action("sendGif", maplit::btreemap!{
    ///     "body".into() => "Tatooine Sunrise.".into(),
    ///     "author".into() => "Luke Skywalker".into(),
    /// }).await?;
    /// println!("{result:?}");
    /// # Ok(())
    /// # }
    pub async fn action(
        &mut self,
        name: &str,
        args: BTreeMap<String, Value>,
    ) -> anyhow::Result<FunctionResult> {
        let (tx, rx) = oneshot::channel();

        let udf_path: UdfPath = name.parse()?;
        let request = ActionRequest { udf_path, args };

        self.request_sender
            .send(ClientRequest::Action(request, tx))?;

        let res = rx.await?;
        Ok(res.await?)
    }

    /// Get a consistent view of the results of multiple queries (query set).
    ///
    /// Returns a [`QuerySetSubscription`] which
    /// implements [`Stream`]<[`QueryResults`]>.
    /// Each item in the stream contains a consistent view
    /// of the results of all the queries in the query set.
    ///
    /// Queries can be added to the query set via [`ConvexClient::subscribe`].
    /// Queries can be removed from the query set via dropping the
    /// [`QuerySubscription`] token returned by [`ConvexClient::subscribe`].
    ///
    ///
    /// [`QueryResults`] is a copy-on-write mapping from [`SubscriberId`] to
    /// its latest result [`Value`].
    ///
    /// ```no_run
    /// # use convex::ConvexClient;
    /// # use futures::StreamExt;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let mut client = ConvexClient::new("https://cool-music-123.convex.cloud").await?;
    /// let mut watch = client.watch_all();
    /// let sub1 = client.subscribe("listMessages", maplit::btreemap!{
    ///     "channel".into() => 1.into(),
    /// }).await?;
    /// let sub2 = client.subscribe("listMessages", maplit::btreemap!{
    ///     "channel".into() => 1.into(),
    /// }).await?;
    /// # Ok(())
    /// # }
    pub fn watch_all(&self) -> QuerySetSubscription {
        QuerySetSubscription::new(BroadcastStream::new(self.watch_receiver.resubscribe()))
    }

    /// Set auth for use when calling Convex functions.
    ///
    /// Set it with a token that you get from your auth provider via their login
    /// flow. If `None` is passed as the token, then auth is unset (logging
    /// out).
    ///
    /// Internally this wraps the static token in a trivial callback and the
    /// same token is re-sent on websocket reconnect.
    ///
    /// <div class="warning">
    ///
    /// Prefer [`ConvexClient::set_auth_callback``] - it will allow fetching a
    /// fresh token after a websocket reconnect. That's important because
    /// the original token might have expired while the socket was
    /// disconnected.
    ///
    /// </div>
    pub async fn set_auth(&mut self, token: Option<String>) {
        let fetcher: Option<AuthTokenFetcher> = token.map(|t| {
            Box::new(move |_force_refresh: bool| {
                let t = t.clone();
                Box::pin(async move { Ok(AuthenticationToken::User(t)) })
                    as Pin<Box<dyn Future<Output = anyhow::Result<AuthenticationToken>> + Send>>
            }) as AuthTokenFetcher
        });
        self.request_sender
            .send(ClientRequest::Authenticate(fetcher))
            .expect("INTERNAL BUG: Worker has gone away");
    }

    /// Set an auth token fetcher callback for use when calling Convex
    /// functions.
    ///
    /// The callback is invoked immediately (with `force_refresh=false`) and
    /// again on every websocket reconnect (with `force_refresh=true`),
    /// allowing dynamic token refresh.
    ///
    /// Pass `None` to clear the callback and log out.
    pub async fn set_auth_callback(&mut self, fetcher: Option<AuthTokenFetcher>) {
        self.request_sender
            .send(ClientRequest::Authenticate(fetcher))
            .expect("INTERNAL BUG: Worker has gone away");
    }

    /// Set admin auth for use when calling Convex functions as a deployment
    /// admin. Not typically required.
    ///
    /// You can get a deploy_key from the Convex dashboard's deployment settings
    /// page. Deployment admins can act as users as part of their
    /// development flow to see how a function would act.
    #[doc(hidden)]
    pub async fn set_admin_auth(
        &mut self,
        deploy_key: String,
        acting_as: Option<UserIdentityAttributes>,
    ) {
        let fetcher: AuthTokenFetcher = Box::new(move |_force_refresh: bool| {
            let deploy_key = deploy_key.clone();
            let acting_as = acting_as.clone();
            Box::pin(async move { Ok(AuthenticationToken::Admin(deploy_key, acting_as)) })
        });
        self.request_sender
            .send(ClientRequest::Authenticate(Some(fetcher)))
            .expect("INTERNAL BUG: Worker has gone away");
    }
    /// Forces an immediate WebSocket reconnect, cancelling any backoff timer
    /// and re-authenticating / resending active subscriptions and pending
    /// mutations.
    pub fn reconnect(&self, reason: impl Into<String>) {
        let _ = self
            .request_sender
            .send(ClientRequest::Reconnect(reason.into()));
    }

    /// Closes the underlying WebSocket connection and pauses reconnect attempts
    /// until [`ConvexClient::resume`] is called. Subscriptions and optimistic
    /// mutations continue to work locally while paused.
    pub fn pause(&self) {
        let _ = self.request_sender.send(ClientRequest::Pause);
    }

    /// Resumes the WebSocket connection after [`ConvexClient::pause`].
    pub fn resume(&self) {
        let _ = self.request_sender.send(ClientRequest::Resume);
    }
}

fn deployment_to_ws_url(mut deployment_url: Url) -> anyhow::Result<Url> {
    let ws_scheme = match deployment_url.scheme() {
        "http" | "ws" => "ws",
        "https" | "wss" => "wss",
        scheme => anyhow::bail!("Unknown scheme {scheme}. Expected http or https."),
    };
    deployment_url
        .set_scheme(ws_scheme)
        .expect("Scheme not supported");
    deployment_url.set_path("api/sync");
    Ok(deployment_url)
}

/// A builder for creating a [`ConvexClient`] with custom configuration.
pub struct ConvexClientBuilder {
    deployment_url: String,
    client_id: Option<String>,
    on_state_change: Option<mpsc::Sender<WebSocketState>>,
    on_connection_status: Option<mpsc::Sender<ConnectionStatus>>,
}

impl ConvexClientBuilder {
    /// Create a new [`ConvexClientBuilder`] with the given deployment URL.
    pub fn new(deployment_url: &str) -> Self {
        Self {
            deployment_url: deployment_url.to_string(),
            client_id: None,
            on_state_change: None,
            on_connection_status: None,
        }
    }

    /// Set a custom client ID for this client.
    pub fn with_client_id(mut self, client_id: &str) -> Self {
        self.client_id = Some(client_id.to_string());
        self
    }

    /// Set a channel to be notified of changes to the WebSocket connection
    /// state.
    pub fn with_on_state_change(mut self, on_state_change: mpsc::Sender<WebSocketState>) -> Self {
        self.on_state_change = Some(on_state_change);
        self
    }

    /// Set a channel to be notified of detailed WebSocket connection status
    /// updates (connected, retry count, has-ever-connected, paused).
    pub fn with_on_connection_status(
        mut self,
        on_connection_status: mpsc::Sender<ConnectionStatus>,
    ) -> Self {
        self.on_connection_status = Some(on_connection_status);
        self
    }

    /// Build the [`ConvexClient`] with the configured options.
    ///
    /// ```no_run
    /// # use convex::ConvexClientBuilder;
    /// # #[tokio::main]
    /// # async fn main() -> anyhow::Result<()> {
    /// let client = ConvexClientBuilder::new("https://cool-music-123.convex.cloud").build().await?;
    /// # Ok(())
    /// # }
    /// ```
    pub async fn build(self) -> anyhow::Result<ConvexClient> {
        ConvexClient::new_from_builder(self).await
    }
}
