// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(not(reifydb_single_threaded))]
use std::sync::Arc;

#[cfg(not(reifydb_single_threaded))]
use reifydb_codec::result_set::ResultSet;
#[cfg(not(reifydb_single_threaded))]
use reifydb_core::actors::server::Operation;
#[cfg(not(reifydb_single_threaded))]
use reifydb_engine_api::call::call_rql;
#[cfg(not(reifydb_single_threaded))]
use reifydb_model::metrics::execution::ExecutionMetrics;
#[cfg(not(reifydb_single_threaded))]
use reifydb_value::{params::Params, value::identity::IdentityId};

#[cfg(not(reifydb_single_threaded))]
use crate::{
	dispatch::dispatch,
	execute::ExecuteError,
	interceptor::{RequestContext, RequestMetadata},
	state::AppState,
};

#[cfg(not(reifydb_single_threaded))]
pub async fn dispatch_binding(
	state: &AppState,
	namespace_path: &str,
	procedure_name: &str,
	params: Params,
	identity: IdentityId,
	metadata: RequestMetadata,
) -> Result<(Vec<ResultSet>, ExecutionMetrics), ExecuteError> {
	let qualified = format!("{namespace_path}::{procedure_name}");
	let call_text = call_rql(&qualified, 0).map_err(|err| ExecuteError::Engine {
		diagnostic: Arc::new(err.diagnostic()),
		rql: qualified,
	})?;

	let ctx = RequestContext {
		identity,
		operation: Operation::Command,
		rql: call_text,
		params,
		metadata,
	};

	dispatch(state, ctx).await
}
