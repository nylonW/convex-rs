use std::collections::{
    BTreeMap,
    BTreeSet,
};

use convex_sync_types::{
    QueryId,
    UdfPath,
};
use imbl::OrdMap;

use super::{
    request_manager::RequestId,
    serialize_path_and_args,
    FunctionResult,
    LocalQuery,
    QueryToken,
};
use crate::Value;

/// A temporary, local change to query results, made while a mutation is in
/// flight so the UI can show its expected outcome right away.
///
/// The update runs once when the mutation is requested, and again each time
/// the server sends new query results, until the mutation completes. So it
/// must give the same outcome every time it runs on the same results, and it
/// must not panic.
///
/// Pass one to
/// [`BaseConvexClient::mutation_with_optimistic_update`](super::BaseConvexClient::mutation_with_optimistic_update).
pub type OptimisticUpdate = Box<dyn Fn(&mut OptimisticLocalStore<'_>) + Send + Sync>;

/// A view of the client's query results, for an [`OptimisticUpdate`] to read
/// and change.
///
/// Changes are temporary. They're discarded once the mutation they were made
/// for completes: on success, in the same step in which the query results
/// that reflect the mutation's write arrive from the server.
pub struct OptimisticLocalStore<'a> {
    query_set: &'a BTreeMap<QueryToken, LocalQuery>,
    results: &'a mut OrdMap<QueryId, FunctionResult>,
}

impl<'a> OptimisticLocalStore<'a> {
    fn query_id(&self, udf_path: &UdfPath, args: &BTreeMap<String, Value>) -> Option<QueryId> {
        let query_token = serialize_path_and_args(udf_path.clone(), args.clone());
        Some(self.query_set.get(&query_token)?.id)
    }

    /// Returns the result of the query `udf_path` called with `args`.
    ///
    /// Returns `None` if the client isn't subscribed to the query, if its
    /// result hasn't loaded yet, or if the query failed.
    pub fn get_query(&self, udf_path: &UdfPath, args: &BTreeMap<String, Value>) -> Option<&Value> {
        match self.results.get(&self.query_id(udf_path, args)?)? {
            FunctionResult::Value(value) => Some(value),
            FunctionResult::ErrorMessage(_) | FunctionResult::ConvexError(_) => None,
        }
    }

    /// Returns the arguments and result of every query `udf_path` that the
    /// client is subscribed to and has a result for.
    ///
    /// The result is `None` for a query that failed. This is useful for
    /// updates that have to change many query results, like the pages of a
    /// paginated list.
    pub fn get_all_queries(
        &self,
        udf_path: &UdfPath,
    ) -> Vec<(&'a BTreeMap<String, Value>, Option<&Value>)> {
        let udf_path = udf_path.clone().canonicalize();
        let mut queries = Vec::new();
        for local_query in self.query_set.values() {
            if local_query.canonicalized_udf_path != udf_path {
                continue;
            }
            let value = match self.results.get(&local_query.id) {
                Some(FunctionResult::Value(value)) => Some(value),
                Some(FunctionResult::ErrorMessage(_) | FunctionResult::ConvexError(_)) => None,
                None => continue,
            };
            queries.push((&local_query.args, value));
        }
        queries
    }

    /// Sets the result of the query `udf_path` called with `args`.
    ///
    /// Passing `None` makes the query look like it's still loading.
    ///
    /// This does nothing while the client isn't subscribed to the query. If
    /// the client subscribes before the mutation completes, the result set
    /// here shows up right away.
    pub fn set_query(
        &mut self,
        udf_path: &UdfPath,
        args: &BTreeMap<String, Value>,
        value: Option<Value>,
    ) {
        let Some(query_id) = self.query_id(udf_path, args) else {
            return;
        };
        match value {
            Some(value) => {
                self.results.insert(query_id, FunctionResult::Value(value));
            },
            None => {
                self.results.remove(&query_id);
            },
        }
    }

    /// Runs `update`, and takes back every change it made if it fails.
    ///
    /// Use this for an update that can fail partway, so that it either
    /// applies as a whole or not at all.
    pub fn transaction<E>(
        &mut self,
        update: impl FnOnce(&mut Self) -> Result<(), E>,
    ) -> Result<(), E> {
        let before = self.results.clone();
        let result = update(self);
        if result.is_err() {
            *self.results = before;
        }
        result
    }
}

/// The query results the client shows: the ones from the server, with the
/// optimistic updates of in-flight mutations applied on top.
#[derive(Default)]
pub(super) struct OptimisticQueryResults {
    /// The latest result the server sent for each subscribed query. These
    /// stay in place over a reconnect, until the server sends new ones.
    server_results: OrdMap<QueryId, FunctionResult>,
    /// The updates of mutations that haven't completed, in request order.
    updates: Vec<(RequestId, OptimisticUpdate)>,
}

impl OptimisticQueryResults {
    /// Records new results from the server, and drops the updates of the
    /// mutations those results reflect.
    pub(super) fn ingest_query_results_from_server<'a>(
        &mut self,
        server_query_results: impl Iterator<Item = (QueryId, &'a FunctionResult)>,
        optimistic_updates_to_drop: &BTreeSet<RequestId>,
    ) {
        for (query_id, result) in server_query_results {
            if self.server_results.get(&query_id) != Some(result) {
                self.server_results.insert(query_id, result.clone());
            }
        }
        self.drop_updates(optimistic_updates_to_drop);
    }

    pub(super) fn add_update(&mut self, request_id: RequestId, update: OptimisticUpdate) {
        self.updates.push((request_id, update));
    }

    /// Drops the updates of the given mutations. Returns whether there were
    /// any.
    pub(super) fn drop_updates(&mut self, request_ids: &BTreeSet<RequestId>) -> bool {
        self.retain_updates(|request_id| !request_ids.contains(&request_id))
    }

    /// Keeps only the updates of the mutations `keep` returns true for.
    /// Returns whether any were dropped.
    pub(super) fn retain_updates(&mut self, keep: impl Fn(RequestId) -> bool) -> bool {
        let num_updates = self.updates.len();
        self.updates.retain(|(request_id, _)| keep(*request_id));
        self.updates.len() != num_updates
    }

    pub(super) fn has_updates(&self) -> bool {
        !self.updates.is_empty()
    }

    /// Forgets the server's result for a query the client unsubscribed from.
    pub(super) fn remove_query(&mut self, query_id: QueryId) {
        self.server_results.remove(&query_id);
    }

    /// Returns the results to show: the server's, with every remaining update
    /// applied in the order the mutations were requested.
    pub(super) fn local_results(
        &self,
        query_set: &BTreeMap<QueryToken, LocalQuery>,
    ) -> OrdMap<QueryId, FunctionResult> {
        let mut results = self.server_results.clone();
        let mut local_store = OptimisticLocalStore {
            query_set,
            results: &mut results,
        };
        for (_, update) in &self.updates {
            update(&mut local_store);
        }
        results
    }
}
