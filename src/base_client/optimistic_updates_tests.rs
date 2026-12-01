//! Tests of optimistic updates in [`BaseConvexClient`], driven by server
//! messages built by hand.
use std::collections::BTreeMap;

use convex_sync_types::{
    ClientMessage,
    ErrorPayload,
    LogLinesMessage,
    QueryId,
    QuerySetModification,
    StateModification,
    StateVersion,
    Timestamp,
    UdfPath,
};
use maplit::btreemap;
use pretty_assertions::assert_eq;
use tokio::sync::oneshot::error::TryRecvError;

use super::{
    BaseConvexClient,
    OptimisticUpdate,
    QueryResults,
    SubscriberId,
};
use crate::{
    sync::ServerMessage,
    FunctionResult,
    Value,
};

/// A [`BaseConvexClient`] and the state version of the server it talks to.
struct Harness {
    client: BaseConvexClient,
    version: StateVersion,
}

impl Harness {
    fn new() -> Self {
        Self {
            client: BaseConvexClient::new(),
            version: StateVersion::initial(),
        }
    }

    /// Sends everything in the client's outgoing queue, and returns the IDs
    /// of the queries it added.
    fn flush(&mut self) -> Vec<QueryId> {
        let mut added = Vec::new();
        while let Some(message) = self.client.pop_next_message() {
            match message {
                ClientMessage::ModifyQuerySet { modifications, .. } => {
                    for modification in modifications {
                        if let QuerySetModification::Add(query) = modification {
                            added.push(query.query_id);
                        }
                    }
                },
                ClientMessage::Mutation { request_id, .. } => {
                    self.client.mark_request_sent(request_id);
                },
                _ => {},
            }
        }
        added
    }

    fn subscribe(&mut self, path: &str, args: BTreeMap<String, Value>) -> (SubscriberId, QueryId) {
        let subscriber_id = self.client.subscribe(udf_path(path), args);
        let added = self.flush();
        assert_eq!(added.len(), 1);
        (subscriber_id, added[0])
    }

    fn mutation(
        &mut self,
        update: OptimisticUpdate,
    ) -> tokio::sync::oneshot::Receiver<FunctionResult> {
        let receiver = self.client.mutation_with_optimistic_update(
            udf_path("messages:send"),
            btreemap! {},
            update,
        );
        self.flush();
        receiver
    }

    /// The server moves to timestamp `ts`, with new values for `queries`.
    fn transition(&mut self, ts: u64, queries: Vec<(QueryId, Value)>) -> QueryResults {
        let end_version = StateVersion {
            ts: timestamp(ts),
            ..self.version
        };
        let message = ServerMessage::Transition {
            start_version: self.version,
            end_version,
            modifications: queries
                .into_iter()
                .map(|(query_id, value)| StateModification::QueryUpdated {
                    query_id,
                    value,
                    journal: None,
                    log_lines: LogLinesMessage(vec![]),
                })
                .collect(),
            client_clock_skew: None,
            server_ts: None,
        };
        self.version = end_version;
        self.client
            .receive_message(message)
            .expect("the transition failed")
            .expect("a transition returns the query results")
    }

    fn mutation_succeeds(&mut self, request_id: u32, ts: u64) -> Option<QueryResults> {
        self.client
            .receive_message(ServerMessage::MutationResponse {
                request_id,
                result: Ok(Value::Null),
                ts: Some(timestamp(ts)),
                log_lines: LogLinesMessage(vec![]),
            })
            .expect("the mutation response failed")
    }

    fn mutation_fails(&mut self, request_id: u32) -> Option<QueryResults> {
        self.client
            .receive_message(ServerMessage::MutationResponse {
                request_id,
                result: Err(ErrorPayload::Message("the mutation threw".into())),
                ts: None,
                log_lines: LogLinesMessage(vec![]),
            })
            .expect("the mutation response failed")
    }

    /// The connection drops and comes back, with the server starting over.
    async fn reconnect(&mut self) {
        self.client.resend_ongoing_queries_mutations().await;
        self.version = StateVersion::initial();
        self.flush();
    }

    /// The connection drops. Returns the journal each query is sent again
    /// with.
    async fn resent_journals(&mut self) -> BTreeMap<QueryId, Option<Option<String>>> {
        self.client.resend_ongoing_queries_mutations().await;
        let mut journals = BTreeMap::new();
        while let Some(message) = self.client.pop_next_message() {
            if let ClientMessage::ModifyQuerySet { modifications, .. } = message {
                for modification in modifications {
                    if let QuerySetModification::Add(query) = modification {
                        journals.insert(query.query_id, query.journal);
                    }
                }
            }
        }
        journals
    }

    fn result(&self, subscriber_id: SubscriberId) -> Option<Value> {
        match self.client.latest_results().get(&subscriber_id)? {
            FunctionResult::Value(value) => Some(value.clone()),
            result => panic!("the query failed: {result:?}"),
        }
    }
}

fn udf_path(path: &str) -> UdfPath {
    path.parse().expect("invalid path")
}

fn timestamp(ts: u64) -> Timestamp {
    Timestamp::try_from(ts).expect("invalid timestamp")
}

fn list(items: &[&str]) -> Value {
    Value::Array(items.iter().map(|item| Value::from(*item)).collect())
}

fn channel(name: &str) -> BTreeMap<String, Value> {
    btreemap! { "channel".into() => name.into() }
}

/// An update that appends `item` to the list `path` called with `args`
/// returns, if it has loaded.
fn append(path: &str, args: BTreeMap<String, Value>, item: &str) -> OptimisticUpdate {
    let path = udf_path(path);
    let item = item.to_string();
    Box::new(move |local_store| {
        let Some(Value::Array(items)) = local_store.get_query(&path, &args) else {
            return;
        };
        let mut items = items.clone();
        items.push(item.as_str().into());
        local_store.set_query(&path, &args, Some(Value::Array(items)));
    })
}

/// An update that sets the result of `path` called with `args`.
fn set(path: &str, args: BTreeMap<String, Value>, value: Option<Value>) -> OptimisticUpdate {
    let path = udf_path(path);
    Box::new(move |local_store| local_store.set_query(&path, &args, value.clone()))
}

#[test]
fn test_update_shows_until_the_server_results_reflect_the_mutation() {
    let mut t = Harness::new();
    let (messages, query_id) = t.subscribe("messages:list", btreemap! {});
    t.transition(1, vec![(query_id, list(&["a"]))]);

    let mut receiver = t.mutation(append("messages:list", btreemap! {}, "b"));
    assert_eq!(t.result(messages), Some(list(&["a", "b"])));

    // The mutation committed at timestamp 5, which the client hasn't seen
    // query results for yet.
    assert!(t.mutation_succeeds(0, 5).is_none());
    assert_eq!(t.result(messages), Some(list(&["a", "b"])));
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));

    // An earlier write by someone else. The update applies on top of it.
    let results = t.transition(3, vec![(query_id, list(&["a", "x"]))]);
    assert_eq!(
        results.get(&messages),
        Some(&FunctionResult::Value(list(&["a", "x", "b"])))
    );
    assert_eq!(receiver.try_recv(), Err(TryRecvError::Empty));

    // The results that reflect the mutation replace the update in one step.
    let results = t.transition(5, vec![(query_id, list(&["a", "x", "b"]))]);
    assert_eq!(
        results.get(&messages),
        Some(&FunctionResult::Value(list(&["a", "x", "b"])))
    );
    assert_eq!(receiver.try_recv(), Ok(FunctionResult::Value(Value::Null)));

    // The update is gone for good.
    t.transition(6, vec![(query_id, list(&["a"]))]);
    assert_eq!(t.result(messages), Some(list(&["a"])));
}

#[test]
fn test_update_is_undone_when_the_mutation_fails() {
    let mut t = Harness::new();
    let (messages, query_id) = t.subscribe("messages:list", btreemap! {});
    t.transition(1, vec![(query_id, list(&["a"]))]);

    let mut receiver = t.mutation(append("messages:list", btreemap! {}, "b"));
    assert_eq!(t.result(messages), Some(list(&["a", "b"])));

    let results = t.mutation_fails(0).expect("the query results changed");
    assert_eq!(
        results.get(&messages),
        Some(&FunctionResult::Value(list(&["a"])))
    );
    assert_eq!(
        receiver.try_recv(),
        Ok(FunctionResult::ErrorMessage("the mutation threw".into()))
    );
}

#[test]
fn test_update_is_dropped_when_the_response_arrives_after_the_transition() {
    let mut t = Harness::new();
    let (messages, query_id) = t.subscribe("messages:list", btreemap! {});
    t.transition(1, vec![(query_id, list(&["a"]))]);
    let mut receiver = t.mutation(append("messages:list", btreemap! {}, "b"));

    // The client can't tell yet that these results reflect the mutation.
    t.transition(5, vec![(query_id, list(&["a", "b"]))]);
    assert_eq!(t.result(messages), Some(list(&["a", "b", "b"])));

    let results = t
        .mutation_succeeds(0, 5)
        .expect("the query results changed");
    assert_eq!(
        results.get(&messages),
        Some(&FunctionResult::Value(list(&["a", "b"])))
    );
    assert_eq!(receiver.try_recv(), Ok(FunctionResult::Value(Value::Null)));
}

#[test]
fn test_mutation_without_an_update_doesnt_change_results() {
    let mut t = Harness::new();
    let (messages, query_id) = t.subscribe("messages:list", btreemap! {});
    t.transition(1, vec![(query_id, list(&["a"]))]);

    let _receiver = t.client.mutation(udf_path("messages:send"), btreemap! {});
    t.flush();
    assert!(t.mutation_fails(0).is_none());
    assert_eq!(t.result(messages), Some(list(&["a"])));
}

#[test]
fn test_updates_apply_in_request_order() {
    let mut t = Harness::new();
    let (messages, query_id) = t.subscribe("messages:list", btreemap! {});
    t.transition(1, vec![(query_id, list(&["a"]))]);

    let _first = t.mutation(append("messages:list", btreemap! {}, "b"));
    let _second = t.mutation(append("messages:list", btreemap! {}, "c"));
    assert_eq!(t.result(messages), Some(list(&["a", "b", "c"])));

    // The second mutation fails. The first one's update stays.
    t.mutation_fails(1);
    assert_eq!(t.result(messages), Some(list(&["a", "b"])));

    let _third = t.mutation(append("messages:list", btreemap! {}, "d"));
    assert_eq!(t.result(messages), Some(list(&["a", "b", "d"])));

    // The first mutation completes. The third one's update stays.
    t.mutation_succeeds(0, 5);
    t.transition(5, vec![(query_id, list(&["a", "b"]))]);
    assert_eq!(t.result(messages), Some(list(&["a", "b", "d"])));
}

#[test]
fn test_update_can_set_a_query_that_hasnt_loaded() {
    let mut t = Harness::new();
    let (messages, _) = t.subscribe("messages:list", btreemap! {});
    assert_eq!(t.result(messages), None);

    let _receiver = t.mutation(set("messages:list", btreemap! {}, Some(list(&["b"]))));
    assert_eq!(t.result(messages), Some(list(&["b"])));

    // Without the update, the query is back to loading.
    let results = t.mutation_fails(0).expect("the query results changed");
    assert_eq!(results.get(&messages), None);
}

#[test]
fn test_update_can_make_a_query_look_like_its_loading() {
    let mut t = Harness::new();
    let (messages, query_id) = t.subscribe("messages:list", btreemap! {});
    t.transition(1, vec![(query_id, list(&["a"]))]);

    let _receiver = t.mutation(set("messages:list", btreemap! {}, None));
    assert_eq!(t.result(messages), None);

    t.mutation_fails(0);
    assert_eq!(t.result(messages), Some(list(&["a"])));
}

#[test]
fn test_update_shows_in_a_query_subscribed_to_later() {
    let mut t = Harness::new();
    // Setting a query the client isn't subscribed to does nothing yet.
    let _receiver = t.mutation(set("messages:list", channel("new"), Some(list(&[]))));
    assert!(t.client.latest_results().is_empty());

    let (messages, query_id) = t.subscribe("messages:list", channel("new"));
    assert_eq!(t.result(messages), Some(list(&[])));

    // After unsubscribing and subscribing again, it's a new query.
    t.client.unsubscribe(messages);
    t.flush();
    let (messages, new_query_id) = t.subscribe("messages:list", channel("new"));
    assert_ne!(query_id, new_query_id);
    assert_eq!(t.result(messages), Some(list(&[])));

    t.mutation_fails(0);
    assert_eq!(t.result(messages), None);
}

#[test]
fn test_update_can_change_every_query_of_a_function() {
    let mut t = Harness::new();
    let (general, general_id) = t.subscribe("messages:list", channel("general"));
    let (random, random_id) = t.subscribe("messages:list", channel("random"));
    let (loading, _) = t.subscribe("messages:list", channel("loading"));
    let (users, users_id) = t.subscribe("users:list", btreemap! {});
    t.transition(
        1,
        vec![
            (general_id, list(&["a"])),
            (random_id, list(&["b"])),
            (users_id, list(&["u"])),
        ],
    );

    let path = udf_path("messages:list");
    let _receiver = t.mutation(Box::new(move |local_store| {
        let queries: Vec<_> = local_store
            .get_all_queries(&path)
            .into_iter()
            .map(|(args, value)| (args, value.cloned()))
            .collect();
        // The query that hasn't loaded isn't listed.
        assert_eq!(queries.len(), 2);
        for (args, value) in queries {
            let Some(Value::Array(mut items)) = value else {
                panic!("the query has no list");
            };
            items.push("!".into());
            local_store.set_query(&path, args, Some(Value::Array(items)));
        }
    }));
    assert_eq!(t.result(general), Some(list(&["a", "!"])));
    assert_eq!(t.result(random), Some(list(&["b", "!"])));
    assert_eq!(t.result(loading), None);
    assert_eq!(t.result(users), Some(list(&["u"])));
}

#[test]
fn test_update_reads_the_query_by_its_canonical_path() {
    let mut t = Harness::new();
    let (messages, query_id) = t.subscribe("messages.js:list", btreemap! {});
    t.transition(1, vec![(query_id, list(&["a"]))]);

    let _receiver = t.mutation(append("messages:list", btreemap! {}, "b"));
    assert_eq!(t.result(messages), Some(list(&["a", "b"])));
}

#[tokio::test]
async fn test_update_survives_a_reconnect() {
    let mut t = Harness::new();
    let (messages, query_id) = t.subscribe("messages:list", btreemap! {});
    t.transition(1, vec![(query_id, list(&["a"]))]);
    let mut receiver = t.mutation(append("messages:list", btreemap! {}, "b"));

    t.reconnect().await;
    // The last results from the server and the update both still show.
    assert_eq!(t.result(messages), Some(list(&["a", "b"])));

    // The response to the resent mutation arrives before the query results
    // of the new connection.
    assert!(t.mutation_succeeds(0, 5).is_none());
    assert_eq!(t.result(messages), Some(list(&["a", "b"])));
    t.transition(5, vec![(query_id, list(&["a", "b"]))]);
    assert_eq!(t.result(messages), Some(list(&["a", "b"])));
    assert_eq!(receiver.try_recv(), Ok(FunctionResult::Value(Value::Null)));
}

#[tokio::test]
async fn test_update_is_undone_when_a_reconnect_fails_the_mutation() {
    let mut t = Harness::new();
    let (messages, query_id) = t.subscribe("messages:list", btreemap! {});
    t.transition(1, vec![(query_id, list(&["a"]))]);
    let mut receiver = t.mutation(append("messages:list", btreemap! {}, "b"));

    // Signing out makes the reconnect fail the mutation, rather than resend
    // it as a different user.
    t.client.set_auth_fetcher(None).await;
    t.flush();
    assert_eq!(t.result(messages), Some(list(&["a", "b"])));

    assert!(t.client.restart().await);
    assert_eq!(t.result(messages), Some(list(&["a"])));
    assert!(matches!(
        receiver.try_recv(),
        Ok(FunctionResult::ErrorMessage(_))
    ));
}

#[tokio::test]
async fn test_reconnect_without_failed_mutations_doesnt_change_results() {
    let mut t = Harness::new();
    let (messages, query_id) = t.subscribe("messages:list", btreemap! {});
    t.transition(1, vec![(query_id, list(&["a"]))]);
    let _receiver = t.mutation(append("messages:list", btreemap! {}, "b"));

    assert!(!t.client.restart().await);
    assert_eq!(t.result(messages), Some(list(&["a", "b"])));
}

/// A transition from `start_version` to timestamp `ts`, with a null result
/// and a journal for each of `queries`.
fn transition_with_journals(
    start_version: StateVersion,
    ts: u64,
    queries: &[(QueryId, Option<&str>)],
) -> ServerMessage {
    ServerMessage::Transition {
        start_version,
        end_version: StateVersion {
            ts: timestamp(ts),
            ..start_version
        },
        modifications: queries
            .iter()
            .map(|(query_id, journal)| StateModification::QueryUpdated {
                query_id: *query_id,
                value: Value::Null,
                journal: journal.map(String::from),
                log_lines: LogLinesMessage(vec![]),
            })
            .collect(),
        client_clock_skew: None,
        server_ts: None,
    }
}

#[tokio::test]
async fn test_queries_are_resent_with_their_journal() {
    let mut t = Harness::new();
    let (_, paginated) = t.subscribe("messages:page", btreemap! {});
    let (_, plain) = t.subscribe("messages:list", btreemap! {});
    t.client
        .receive_message(transition_with_journals(
            t.version,
            1,
            &[(paginated, Some("the page ends here")), (plain, None)],
        ))
        .expect("the transition failed");

    assert_eq!(
        t.resent_journals().await,
        btreemap! {
            paginated => Some(Some("the page ends here".to_string())),
            plain => Some(None),
        }
    );
}

#[tokio::test]
async fn test_rejected_transition_doesnt_change_the_journal() {
    let mut t = Harness::new();
    let (_, paginated) = t.subscribe("messages:page", btreemap! {});
    let first = transition_with_journals(t.version, 1, &[(paginated, Some("from the first"))]);
    t.client
        .receive_message(first)
        .expect("the transition failed");

    // Starts from the initial version, which the client has moved on from.
    let stale = transition_with_journals(t.version, 2, &[(paginated, Some("from the stale"))]);
    assert!(t.client.receive_message(stale).is_err());

    assert_eq!(
        t.resent_journals().await,
        btreemap! { paginated => Some(Some("from the first".to_string())) }
    );
}

#[test]
fn test_failed_transaction_leaves_no_changes() {
    let mut t = Harness::new();
    let (messages, messages_id) = t.subscribe("messages:list", btreemap! {});
    let (count, count_id) = t.subscribe("messages:count", btreemap! {});
    t.transition(
        1,
        vec![(messages_id, list(&["a"])), (count_id, Value::Float64(1.0))],
    );

    let _first = t.mutation(append("messages:list", btreemap! {}, "x"));
    // Changes the list and then the count, and fails in between once the
    // list has more than two items.
    let _second = t.mutation(Box::new(|local_store| {
        let messages = udf_path("messages:list");
        let count = udf_path("messages:count");
        let _ = local_store.transaction(|local_store| {
            let Some(Value::Array(items)) = local_store.get_query(&messages, &btreemap! {}) else {
                return Err(());
            };
            let mut items = items.clone();
            items.push("b".into());
            let num_items = items.len();
            local_store.set_query(&messages, &btreemap! {}, Some(Value::Array(items)));
            if num_items > 3 {
                return Err(());
            }
            let num_items = Value::Float64(num_items as f64);
            local_store.set_query(&count, &btreemap! {}, Some(num_items));
            Ok(())
        });
    }));
    assert_eq!(t.result(messages), Some(list(&["a", "x", "b"])));
    assert_eq!(t.result(count), Some(Value::Float64(3.0)));

    // The updates run again on the new results. The second one fails now,
    // after changing the list. That change is taken back, and the first
    // update's stays.
    t.transition(
        2,
        vec![
            (messages_id, list(&["a", "c"])),
            (count_id, Value::Float64(2.0)),
        ],
    );
    assert_eq!(t.result(messages), Some(list(&["a", "c", "x"])));
    assert_eq!(t.result(count), Some(Value::Float64(2.0)));
}
