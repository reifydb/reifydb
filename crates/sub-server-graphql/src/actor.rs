// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_engine_api::engine::StandardEngine;
use reifydb_model::{interface::catalog::policy::SessionOp, metrics::execution::ExecutionMetrics};
use reifydb_rql_graphql::{parse::parse_document, plan_query};
use reifydb_runtime::{
	actor::{
		context::Context,
		reply::Reply,
		traits::{Actor, Directive},
	},
	context::clock::{Clock, Instant},
};
use reifydb_sub_server::dispatch::Measured;
use reifydb_value::{
	error::ValueError,
	value::{duration::Duration, identity::IdentityId},
};
use tracing::error;

use crate::{
	read::{Answered, Deadline, ReadLimits, is_expected, read},
	request::GraphqlRequest,
	response::GraphqlResponse,
	schema::SchemaCache,
	state::GraphqlLimits,
};

pub enum GraphqlMessage {
	Execute {
		identity: IdentityId,
		request: GraphqlRequest,
		reply: Reply<Measured<GraphqlResponse>>,
	},
	Stop,
}

pub struct GraphqlActor {
	pub engine: StandardEngine,
	pub schemas: SchemaCache,
	pub limits: GraphqlLimits,
	pub query_timeout: Duration,
	pub clock: Clock,
}

impl GraphqlActor {
	pub fn execute(&self, identity: IdentityId, request: &GraphqlRequest) -> Measured<GraphqlResponse> {
		let started = self.clock.instant();
		let mut measured = match self.answer(identity, request, started.clone()) {
			Ok(answered) => Measured {
				result: GraphqlResponse::answer(answered.node),
				metrics: answered.metrics,
				rows: answered.rows,
			},
			Err(refused) => Measured {
				result: refused,
				metrics: ExecutionMetrics::default(),
				rows: 0,
			},
		};
		measured.metrics.compute = Duration::from_std(started.elapsed());
		measured
	}

	fn answer(
		&self,
		identity: IdentityId,
		request: &GraphqlRequest,
		started: Instant,
	) -> Result<Answered, GraphqlResponse> {
		let document = parse_document(&request.query, self.limits.parse)?;
		if self.engine.is_shutting_down() {
			return Err(GraphqlResponse::unavailable());
		}
		let mut tx = self.engine.begin_query(identity).map_err(without_data)?;
		self.engine.check_session(&mut tx, SessionOp::Query).map_err(session_refused)?;
		let schema = self.schemas.get(&self.engine.catalog(), &mut tx).map_err(without_data)?;
		let operation = request.operation.as_deref();
		let plan = plan_query(&schema, &document, operation, &request.variables, self.limits.plan)?;
		let limits = ReadLimits {
			rows_max: self.limits.rows_max,
			answer_bytes_max: self.limits.answer_bytes_max,
			deadline: Some(Deadline {
				started,
				budget: self.query_timeout,
			}),
		};
		Ok(read(&mut tx, &schema, &plan, &limits)?)
	}
}

impl Actor for GraphqlActor {
	type State = ();
	type Message = GraphqlMessage;

	fn init(&self, _ctx: &Context<Self::Message>) -> Self::State {}

	fn handle(&self, _state: &mut (), message: GraphqlMessage, _ctx: &Context<GraphqlMessage>) -> Directive {
		match message {
			GraphqlMessage::Execute {
				identity,
				request,
				reply,
			} => {
				reply.send(self.execute(identity, &request));
				Directive::Continue
			}
			GraphqlMessage::Stop => Directive::Stop,
		}
	}
}

pub(crate) fn session_refused(error: ValueError) -> GraphqlResponse {
	let code = error.0.code.as_str();
	if code == "SESSION_001" {
		return GraphqlResponse::denied(error.0.message.clone());
	}
	if is_expected(&error) && !code.starts_with("POLICY_") {
		return GraphqlResponse::unavailable();
	}
	error!("the session policy failed: {error}");
	GraphqlResponse::denied("the session policy failed".to_string())
}

pub(crate) fn without_data(error: ValueError) -> GraphqlResponse {
	match is_expected(&error) {
		true => GraphqlResponse::unavailable(),
		false => panic!("graphql request failed: {error}"),
	}
}
