// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use axum::{extract::FromRef, http::HeaderValue};
use reifydb_rql_graphql::{compiler::compiler::plan::PlanLimits, parse::ParseLimits};
use reifydb_runtime::actor::{mailbox::ActorRef, system::ActorHandle};
use reifydb_sub_server::state::AppState;

use crate::{
	actor::{GraphqlActor, GraphqlMessage},
	schema::SchemaCache,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct GraphqlLimits {
	pub query_bytes_max: usize,
	pub parse: ParseLimits,
	pub plan: PlanLimits,
	pub rows_max: usize,
}

impl Default for GraphqlLimits {
	fn default() -> Self {
		Self {
			query_bytes_max: 20_000,
			parse: ParseLimits::default(),
			plan: PlanLimits::default(),
			rows_max: 100_000,
		}
	}
}

#[derive(Clone)]
pub struct GraphqlServerState {
	pub state: AppState,
	pub schemas: SchemaCache,
	pub limits: GraphqlLimits,
	pub graphiql: bool,
	pub origins: Vec<HeaderValue>,
}

impl FromRef<GraphqlServerState> for AppState {
	fn from_ref(state: &GraphqlServerState) -> Self {
		state.state.clone()
	}
}

pub struct GraphqlActorHandle {
	pub handle: ActorHandle<GraphqlMessage>,
}

impl GraphqlServerState {
	pub fn spawn_actor(&self) -> (ActorRef<GraphqlMessage>, GraphqlActorHandle) {
		let actor = GraphqlActor {
			engine: self.state.engine_clone(),
			schemas: self.schemas.clone(),
			limits: self.limits,
			query_timeout: self.state.query_timeout(),
			clock: self.state.clock().clone(),
		};
		let handle = self.state.spawner().spawn_ephemeral("graphql-req", actor);
		let actor_ref = handle.actor_ref().clone();
		(
			actor_ref,
			GraphqlActorHandle {
				handle,
			},
		)
	}
}

impl Drop for GraphqlActorHandle {
	fn drop(&mut self) {
		let _ = self.handle.actor_ref().send(GraphqlMessage::Stop);
	}
}
