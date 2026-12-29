// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, sync::Arc, time::Duration as StdDuration};

use reifydb_core::actors::server::ServerMessage;
use reifydb_model::interface::catalog::id::ephemeral_subscription::EphemeralSubscriptionId;
use reifydb_runtime::actor::system::ActorHandle;
use reifydb_sub_server::{
	auth::AuthError,
	format::WireFormat,
	interceptor::RequestInterceptorChain,
	state::{AppState, StateConfig},
};
use reifydb_sub_subscription_durable::consumer::DurableSubscriptionConsumers;
use reifydb_testing::{engine::TestEngine, prelude::*};
use reifydb_value::value::{duration::Duration, identity::IdentityId, uuid::Uuid7};
use serde_json::{Value as JsonValue, from_str, json};
use tokio::{
	runtime::{Builder, Runtime},
	sync::{mpsc, watch},
	task::JoinHandle,
	time::timeout,
};

use super::{
	ConnectionContext, WsResponse, cleanup_connection_ephemeral_subscriptions, process_message, required_access,
	spawn_connection_actor,
};
use crate::{
	acceptor::Access,
	durable_subscription::handler::close_durable_consumers_on_identity_change,
	ephemeral_subscription::registry::{EphemeralSubscriptionRegistry, PushMessage, WsWireSink},
	handler::auth::auth_error_response,
	protocol::{
		DurableSubscriptionAcknowledgeRequest, DurableSubscriptionCancelRequest,
		DurableSubscriptionConsumeRequest, DurableSubscriptionExtendRequest, RequestPayload,
	},
};

#[test]
fn storage_failure_reports_an_internal_error_not_a_failed_auth() {
	assert_eq!(
		auth_error_response(&AuthError::InvalidToken).0,
		"AUTH_FAILED",
		"a token that was never issued is the client's fault"
	);
	assert_eq!(auth_error_response(&AuthError::Expired).0, "AUTH_FAILED", "an expired token is the client's fault");
	assert_eq!(
		auth_error_response(&AuthError::Internal).0,
		"INTERNAL_ERROR",
		"authentication that could not reach storage is the server's fault"
	);
}

#[test]
fn a_closing_connection_that_cannot_unregister_its_ephemeral_subscriptions_fails() {
	let engine = TestEngine::new();
	let (clock, rng) = (engine.inner().clock().clone(), engine.inner().rng().clone());
	let registry = Arc::new(EphemeralSubscriptionRegistry::new(clock.clone()));
	let connection_id = Uuid7::generate(&clock, &rng);
	let (push_tx, _push_rx) = mpsc::unbounded_channel();
	registry.ephemeral_subscribe(
		EphemeralSubscriptionId(11),
		connection_id,
		WsWireSink::new(push_tx),
		WireFormat::Results,
		false,
		Duration::zero(),
		Duration::zero(),
	);

	let error = Builder::new_current_thread()
		.enable_all()
		.build()
		.expect("test runtime")
		.block_on(cleanup_connection_ephemeral_subscriptions(engine.inner(), &registry, connection_id))
		.expect_err("the engine has no subscription service, so unregistering must fail");

	assert!(
		error.0.message.contains("could not unregister subscription 11"),
		"the failure must name the subscription: {}",
		error.0.message
	);
}

struct Connection {
	engine: TestEngine,
	runtime: Runtime,
	state: AppState,
	actor: ActorHandle<ServerMessage>,
	consumers: DurableSubscriptionConsumers,
	registry: Arc<EphemeralSubscriptionRegistry>,
	connection_id: Uuid7,
	identity: Option<IdentityId>,
	auth_token: Option<String>,
	push_tx: mpsc::UnboundedSender<PushMessage>,
	push_rx: mpsc::UnboundedReceiver<PushMessage>,
	deferred_tx: mpsc::UnboundedSender<WsResponse>,
	shutdown: watch::Sender<bool>,
	remote_tasks: HashMap<EphemeralSubscriptionId, JoinHandle<()>>,
	hydration_tasks: Vec<JoinHandle<()>>,
	claim_tasks: Vec<JoinHandle<()>>,
	access: Access,
}

fn connection(access: Access) -> Connection {
	let engine = TestEngine::new();
	let (clock, rng) = (engine.inner().clock().clone(), engine.inner().rng().clone());
	let state = AppState::new(
		engine.inner().spawner(),
		engine.inner().clone(),
		engine.auth_service_factory().build(),
		StateConfig::new(),
		RequestInterceptorChain::default(),
		clock.clone(),
		rng.clone(),
	);
	let connection_id = Uuid7::generate(&clock, &rng);
	let (actor, _) = spawn_connection_actor(&state, connection_id);
	let (push_tx, push_rx) = mpsc::unbounded_channel();
	let (deferred_tx, _deferred_rx) = mpsc::unbounded_channel();
	let (shutdown, _) = watch::channel(false);

	Connection {
		runtime: Builder::new_multi_thread().worker_threads(2).enable_all().build().expect("test runtime"),
		consumers: DurableSubscriptionConsumers::new(engine.inner().clone()),
		registry: Arc::new(EphemeralSubscriptionRegistry::new(clock)),
		engine,
		state,
		actor,
		connection_id,
		identity: Some(TestEngine::identity()),
		auth_token: None,
		push_tx,
		push_rx,
		deferred_tx,
		shutdown,
		remote_tasks: HashMap::new(),
		hydration_tasks: Vec::new(),
		claim_tasks: Vec::new(),
		access,
	}
}

impl Connection {
	fn send(&mut self, request: JsonValue) -> JsonValue {
		let text = request.to_string();
		let mut conn = ConnectionContext {
			state: &self.state,
			actor_ref: self.actor.actor_ref(),
			identity: &mut self.identity,
			auth_token: &mut self.auth_token,
			connection_id: self.connection_id,
			registry: &self.registry,
			durable: Some(&self.consumers),
			push_tx: self.push_tx.clone(),
			remote_tasks: &mut self.remote_tasks,
			hydration_tasks: &mut self.hydration_tasks,
			claim_tasks: &mut self.claim_tasks,
			deferred_tx: self.deferred_tx.clone(),
			shutdown: self.shutdown.subscribe(),
			access: self.access,
		};
		let response = self
			.runtime
			.block_on(process_message(&text, &mut conn))
			.expect("the request must not fail the connection");
		match response {
			Some(WsResponse::Text(text)) => from_str(&text).expect("the response is JSON"),
			Some(WsResponse::Binary(_)) => panic!("expected a text response"),
			None => panic!("expected a response"),
		}
	}

	fn identity_changed_from(&mut self, before: Option<IdentityId>) {
		let conn = ConnectionContext {
			state: &self.state,
			actor_ref: self.actor.actor_ref(),
			identity: &mut self.identity,
			auth_token: &mut self.auth_token,
			connection_id: self.connection_id,
			registry: &self.registry,
			durable: Some(&self.consumers),
			push_tx: self.push_tx.clone(),
			remote_tasks: &mut self.remote_tasks,
			hydration_tasks: &mut self.hydration_tasks,
			claim_tasks: &mut self.claim_tasks,
			deferred_tx: self.deferred_tx.clone(),
			shutdown: self.shutdown.subscribe(),
			access: self.access,
		};
		close_durable_consumers_on_identity_change(&conn, before);
	}

	fn consume_feed(&mut self) -> String {
		self.engine.admin("create namespace app");
		self.engine.admin("create table app::t { id: int32 } with { time: processing }");
		self.engine.admin("create durable subscription app::feed { id: int32 } as { from app::t map { id } }");
		let response = self.send(durable_consume_request());
		assert_eq!(
			response["type"], "DurableSubscriptionConsuming",
			"the consume must be admitted: {response}"
		);
		response["payload"]["consumer_id"].as_str().expect("the reply carries the consumer id").to_string()
	}

	fn next_push(&mut self) -> Option<PushMessage> {
		self.runtime.block_on(async {
			timeout(StdDuration::from_secs(5), self.push_rx.recv()).await.ok().flatten()
		})
	}
}

fn durable_consume_request() -> JsonValue {
	json!({
		"id": "1",
		"type": "DurableSubscriptionConsume",
		"payload": { "subscription": "app::feed", "worker": "w1" }
	})
}

fn durable_requests() -> Vec<JsonValue> {
	vec![
		durable_consume_request(),
		json!({
			"id": "1",
			"type": "DurableSubscriptionAcknowledge",
			"payload": { "consumer_id": "d-1", "accept": ["token"] }
		}),
		json!({
			"id": "1",
			"type": "DurableSubscriptionExtend",
			"payload": { "consumer_id": "d-1", "tokens": ["token"], "by": "5s" }
		}),
		json!({
			"id": "1",
			"type": "DurableSubscriptionCancel",
			"payload": { "consumer_ids": ["d-1"] }
		}),
	]
}

#[test]
fn the_durable_subscription_requests_need_command_access() {
	let payloads = [
		RequestPayload::DurableSubscriptionConsume(DurableSubscriptionConsumeRequest {
			subscription: "app::feed".to_string(),
			worker: "w1".to_string(),
			batch: None,
			lease_ttl: None,
			format: WireFormat::Results,
		}),
		RequestPayload::DurableSubscriptionAcknowledge(DurableSubscriptionAcknowledgeRequest {
			consumer_id: "d-1".to_string(),
			accept: Vec::new(),
			release: Vec::new(),
			reject: Vec::new(),
		}),
		RequestPayload::DurableSubscriptionExtend(DurableSubscriptionExtendRequest {
			consumer_id: "d-1".to_string(),
			tokens: Vec::new(),
			by: "5s".to_string(),
		}),
		RequestPayload::DurableSubscriptionCancel(DurableSubscriptionCancelRequest {
			consumer_ids: Vec::new(),
		}),
	];

	for payload in &payloads {
		assert_eq!(required_access(payload), Access::Command, "{payload:?} settles or leases queue items");
	}
}

#[test]
fn a_query_connection_is_forbidden_every_durable_subscription_request() {
	let mut conn = connection(Access::Query);

	for request in durable_requests() {
		let response = conn.send(request.clone());

		assert_eq!(response["type"], "Err", "{request} must be refused: {response}");
		assert_eq!(response["payload"]["diagnostic"]["value"]["code"], "FORBIDDEN", "{request}: {response}");
	}
}

#[test]
fn a_command_connection_reaches_the_durable_subscription_handlers() {
	let mut conn = connection(Access::Command);

	let response = conn.send(durable_consume_request());

	assert_eq!(
		response["payload"]["diagnostic"]["value"]["code"], "CA_142",
		"the request must pass the access check and reach the lookup: {response}"
	);
}

#[test]
fn an_identity_change_closes_the_consumers_of_the_connection() {
	let mut conn = connection(Access::Command);
	let consumer_id = conn.consume_feed();
	let before = conn.identity;

	conn.identity = Some(IdentityId::anonymous());
	conn.identity_changed_from(before);

	match conn.next_push() {
		Some(PushMessage::DurableSubscriptionClosed {
			consumer_id: closed,
			reason,
		}) => {
			assert_eq!(closed, consumer_id);
			assert_eq!(reason.expect("an identity change is a reasoned close").code, "DSUBS_007");
		}
		_ => panic!("expected the consumer to be closed"),
	}
	assert!(conn.consumers.consumer_stats().is_empty(), "the closed consumer must leave the registry");
}

#[test]
fn an_unchanged_identity_keeps_the_consumers_of_the_connection() {
	let mut conn = connection(Access::Command);
	conn.consume_feed();
	let before = conn.identity;

	conn.identity_changed_from(before);

	assert_eq!(conn.consumers.consumer_stats().len(), 1, "a re-auth as the same identity must not close");
	let response = conn.send(json!({
		"id": "2",
		"type": "DurableSubscriptionCancel",
		"payload": { "consumer_ids": ["d-1"] }
	}));
	assert_eq!(response["type"], "DurableSubscriptionCancelled", "{response}");
	drop(conn.push_tx);
	assert!(conn.runtime.block_on(conn.push_rx.recv()).is_none(), "an unchanged identity must push no close");
}
