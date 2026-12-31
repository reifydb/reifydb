// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{panic::resume_unwind, sync::Arc};

use reifydb_engine_api::ephemeral_subscription::HydrateError;
use reifydb_model::{
	error::diagnostic::ephemeral_subscription::ephemeral_subscription_catalog_changed,
	interface::catalog::{
		ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscriptionRows},
		policy::SessionOp,
	},
};
use reifydb_rql_graphql::{
	compiler::compiler::plan::{OperationPlan, SubscriptionPlan},
	document::{Definition, Document, executable::OperationType},
	parse::parse_document,
	plan_operation,
	schema::{Schema, address::Address},
};
use reifydb_sub_core::{
	cleanup::cleanup_ephemeral_subscription_sync,
	errors::CreateEphemeralSubscriptionError,
	handler::{EphemeralSubscribeError, handle_ephemeral_subscribe},
	registry::ConnectionId,
};
use reifydb_sub_server::{execute::ExecuteError, interceptor::RequestMetadata};
use reifydb_transaction_api::staged::StagedCommit;
use reifydb_value::{params::Params, value::identity::IdentityId};
use tokio::{
	runtime::Handle,
	select,
	sync::{mpsc, watch},
	task::spawn_blocking,
	time::interval,
};
use tracing::error;

use crate::{
	actor::{session_refused, without_data},
	handler::not_executed,
	read::{Deadline, ReadLimits, ReadStop},
	request::GraphqlRequest,
	response::{GraphqlError, GraphqlResponse},
	state::GraphqlServerState,
	ws::{
		changes::{end_error, read_changes},
		message::{Outgoing, ServerMessage},
		queue::{ChangeQueue, Queued, SubscriptionEnd},
		sink::{Commits, GraphqlWireSink},
	},
};

const CHECKS_PER_WAIT: u32 = 8;

pub struct LiveSubscription {
	pub id: String,
	pub connection: ConnectionId,
	pub identity: IdentityId,
	pub address: Address,
	pub schema: Arc<Schema>,
	pub plan: SubscriptionPlan,
	pub queue: ChangeQueue,
}

struct Registered {
	state: GraphqlServerState,
	connection: ConnectionId,
	queue: ChangeQueue,
	shutdown: watch::Receiver<bool>,
	runtime: Handle,
}

impl Drop for Registered {
	fn drop(&mut self) {
		self.queue.end(SubscriptionEnd::Closed);
		let ids = self.state.registry.cleanup_connection(self.connection);
		if ids.is_empty() || *self.shutdown.borrow() {
			return;
		}
		let engine = self.state.state.engine_clone();
		let shutdown = self.shutdown.clone();
		self.runtime.spawn_blocking(move || {
			for id in ids {
				if let Err(error) = cleanup_ephemeral_subscription_sync(&engine, id)
					&& !*shutdown.borrow()
				{
					panic!("graphql subscription {id} failed to clean up: {error}");
				}
			}
		});
	}
}

impl LiveSubscription {
	pub async fn run(
		self,
		state: GraphqlServerState,
		metadata: RequestMetadata,
		out: mpsc::Sender<Outgoing>,
		shutdown: watch::Receiver<bool>,
	) {
		let registered = Registered {
			state: state.clone(),
			connection: self.connection,
			queue: self.queue.clone(),
			shutdown: shutdown.clone(),
			runtime: Handle::current(),
		};
		let last = match self.subscribe(&state, metadata, shutdown).await {
			Ok(()) => self.follow(&state, &out).await,
			Err(errors) => Some(self.failed(errors)),
		};
		drop(registered);
		if let Some(last) = last {
			let _ = out.send(last.into()).await;
		}
	}

	async fn subscribe(
		&self,
		state: &GraphqlServerState,
		metadata: RequestMetadata,
		shutdown: watch::Receiver<bool>,
	) -> Result<(), Vec<GraphqlError>> {
		let read = &self.plan.reads[0];
		let options = EphemeralSubscribeOptions {
			rows: EphemeralSubscriptionRows {
				hydrate: self.plan.options.hydrate,
				rows_max: self.plan.options.rows_max,
			},
			throttle: self.plan.options.throttle,
			linger: self.plan.options.linger,
		};
		let params = Params::Named(Arc::new(read.params.iter().cloned().collect()));
		let sink = GraphqlWireSink {
			queue: self.queue.clone(),
		};
		handle_ephemeral_subscribe(
			&state.state.ephemeral_subscribe_host(metadata),
			self.connection,
			self.identity,
			&[(read.rql.clone(), params, options)],
			sink,
			&state.registry,
			Commits,
			shutdown,
		)
		.await
		.unwrap_or_else(|error| panic!("graphql subscription '{}' failed: {error}", read.path.join(".")))
		.map(|_| ())
		.map_err(|error| self.not_subscribed(error))
	}

	async fn follow(&self, state: &GraphqlServerState, out: &mpsc::Sender<Outgoing>) -> Option<ServerMessage> {
		loop {
			let commit = match self.queue.next().await {
				Queued::Commit(commit) => commit,
				Queued::End(end) => return Some(self.ended(end)),
			};
			let response = match self.read(state, commit).await {
				Ok(response) => response,
				Err(errors) => return Some(self.failed(errors)),
			};
			if !self.send(state, out, response).await {
				return match self.queue.next().await {
					Queued::End(end) => Some(self.ended(end)),
					Queued::Commit(_) => None,
				};
			}
			self.queue.sent();
		}
	}

	async fn send(
		&self,
		state: &GraphqlServerState,
		out: &mpsc::Sender<Outgoing>,
		response: GraphqlResponse,
	) -> bool {
		let mut checks = interval(state.limits.queue.wait_max.to_std() / CHECKS_PER_WAIT);
		loop {
			select! {
				biased;
				permit = out.reserve() => {
					let Ok(permit) = permit else {
						return false;
					};
					permit.send(ServerMessage::Next {
						id: self.id.clone(),
						response,
					}
					.into());
					return true;
				}
				_ = checks.tick() => {
					if self.queue.is_overdue() {
						self.queue.end(SubscriptionEnd::TooSlow);
						return false;
					}
				}
			}
		}
	}

	async fn read(
		&self,
		state: &GraphqlServerState,
		commit: StagedCommit,
	) -> Result<GraphqlResponse, Vec<GraphqlError>> {
		let (state, identity) = (state.clone(), self.identity);
		let (address, schema, plan) = (self.address.clone(), self.schema.clone(), self.plan.clone());
		let read = move || {
			let engine = state.state.engine();
			let lease = commit.iter().find_map(|batch| batch.lease.as_ref());
			let lease = lease.expect("a commit of a local table or view holds its version");
			let mut tx = engine.begin_query_at_version(lease, identity).map_err(without_data)?;
			let limits = ReadLimits {
				rows_max: state.limits.rows_max,
				answer_bytes_max: state.limits.answer_bytes_max,
				deadline: Some(Deadline {
					started: state.state.clock().instant(),
					budget: state.state.query_timeout(),
				}),
			};
			match read_changes(&mut tx, &plan, &commit, &limits) {
				Ok(answered) => Ok(GraphqlResponse::answer(answered.node)),
				Err(
					stop @ ReadStop::Unexpected {
						..
					},
				) if schema_changed(&state, identity, &address, &schema)? => {
					error!("a graphql subscription ended with its old schema: {stop}");
					let reason = ephemeral_subscription_catalog_changed();
					let mut changed = GraphqlResponse::unavailable();
					changed.errors = vec![end_error(&plan, reason)];
					Err(changed)
				}
				Err(stop) => Err(stop.into()),
			}
		};
		match spawn_blocking(read).await {
			Ok(read) => read.map_err(|refused: GraphqlResponse| refused.errors),
			Err(error) if error.is_cancelled() => Err(GraphqlResponse::unavailable().errors),
			Err(error) => resume_unwind(error.into_panic()),
		}
	}

	fn ended(&self, end: SubscriptionEnd) -> ServerMessage {
		match end {
			SubscriptionEnd::Closed => ServerMessage::Complete {
				id: self.id.clone(),
			},
			SubscriptionEnd::Ended(reason) => self.failed(vec![end_error(&self.plan, reason)]),
			SubscriptionEnd::TooSlow => self.failed(vec![self.error(
				"the subscription ended because the client reads its changes too slowly".to_string(),
				None,
			)]),
		}
	}

	fn not_subscribed(&self, error: EphemeralSubscribeError<ExecuteError>) -> Vec<GraphqlError> {
		let field = self.plan.reads[0].path.join(".");
		match error {
			EphemeralSubscribeError::Create {
				error:
					CreateEphemeralSubscriptionError::Execute(ExecuteError::Engine {
						diagnostic,
						..
					}),
				..
			} => {
				let code = diagnostic.code.as_str();
				if code == "SESSION_001" || code.starts_with("ESUBS_") {
					let message = diagnostic.message.clone();
					return vec![self.error(message, Some(diagnostic.code.clone()))];
				}
				error!("subscribing to '{field}' failed: {diagnostic:?}");
				vec![self.error(format!("subscribing to '{field}' failed"), None)]
			}
			EphemeralSubscribeError::Create {
				error: CreateEphemeralSubscriptionError::Execute(error),
				..
			} => not_executed(error).errors,
			EphemeralSubscribeError::HydrationFailed {
				error: HydrateError::Engine(error),
				..
			} => vec![end_error(&self.plan, *error.0)],
			EphemeralSubscribeError::HydrationFailed {
				error: error @ HydrateError::UnsupportedSourceType,
				..
			} => vec![self.error(error.wire_message(), Some(error.wire_code().to_string()))],
			EphemeralSubscribeError::HydrationBackpressure => vec![self.error(
				"too many changes arrived during the first load, use a smaller 'hydrate'".to_string(),
				None,
			)],
			other => {
				error!("subscribing to '{field}' failed: {other:?}");
				GraphqlResponse::unavailable().errors
			}
		}
	}

	fn error(&self, message: String, code: Option<String>) -> GraphqlError {
		GraphqlError {
			message,
			locations: vec![self.plan.reads[0].pos],
			path: Vec::new(),
			code,
		}
	}

	fn failed(&self, errors: Vec<GraphqlError>) -> ServerMessage {
		ServerMessage::Error {
			id: self.id.clone(),
			errors,
		}
	}
}

fn schema_changed(
	state: &GraphqlServerState,
	identity: IdentityId,
	address: &Address,
	schema: &Arc<Schema>,
) -> Result<bool, GraphqlResponse> {
	let engine = state.state.engine();
	let mut tx = engine.begin_query(identity).map_err(without_data)?;
	let current = state.schemas.get(&engine.catalog(), &mut tx, address).map_err(without_data)?;
	Ok(!current.is_ok_and(|current| Arc::ptr_eq(&current, schema)))
}

pub(crate) fn plan_subscription(
	state: &GraphqlServerState,
	identity: IdentityId,
	address: &Address,
	request: &GraphqlRequest,
) -> Result<Option<(Arc<Schema>, SubscriptionPlan)>, GraphqlResponse> {
	let operation = request.operation.as_deref();
	if request.query.len() > state.limits.query_bytes_max || !request.query.contains("subscription") {
		return Ok(None);
	}
	let document = match parse_document(&request.query, state.limits.parse) {
		Ok(document) if chooses_subscription(&document, operation) => document,
		_ => return Ok(None),
	};
	let engine = state.state.engine();
	if engine.is_shutting_down() {
		return Err(GraphqlResponse::unavailable());
	}
	let mut tx = engine.begin_query(identity).map_err(without_data)?;
	engine.check_session(&mut tx, SessionOp::EphemeralSubscription).map_err(session_refused)?;
	let schema = state.schemas.get(&engine.catalog(), &mut tx, address).map_err(without_data)??;
	match plan_operation(&schema, &document, operation, &request.variables, state.limits.plan)? {
		OperationPlan::Subscription(plan) => Ok(Some((schema, plan))),
		OperationPlan::Query(_) => Ok(None),
	}
}

fn chooses_subscription(document: &Document, name: Option<&str>) -> bool {
	let mut operations = document.definitions.iter().filter_map(|definition| match definition {
		Definition::Operation(operation) => Some(&operation.node),
		_ => None,
	});
	let chosen = match name {
		Some(name) => {
			operations.find(|operation| operation.name.as_ref().is_some_and(|own| own.node.0 == name))
		}
		None => operations.next().filter(|_| operations.next().is_none()),
	};
	chosen.is_some_and(|operation| operation.ty == OperationType::Subscription)
}
