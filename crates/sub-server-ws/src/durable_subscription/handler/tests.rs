// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sub_server::format::WireFormat;
use reifydb_sub_subscription_durable::consumer::DurableSubscriptionConsumers;
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::value::{identity::IdentityId, uuid::Uuid7};
use tokio::{
	runtime::{Builder, Runtime},
	sync::mpsc,
};

use super::{acknowledge, cancel, consume, extend};
use crate::protocol::{
	DurableSubscriptionAcknowledgeRequest, DurableSubscriptionCancelRequest, DurableSubscriptionConsumeRequest,
	DurableSubscriptionExtendRequest,
};

struct Fixture {
	runtime: Runtime,
	consumers: DurableSubscriptionConsumers,
	connection: Uuid7,
	identity: Option<IdentityId>,
}

fn fixture() -> Fixture {
	let engine = TestEngine::new();
	let connection = Uuid7::generate(engine.inner().clock(), engine.inner().rng());
	Fixture {
		runtime: Builder::new_current_thread().enable_all().build().expect("test runtime"),
		consumers: DurableSubscriptionConsumers::new(engine.inner().clone()),
		connection,
		identity: Some(TestEngine::identity()),
	}
}

fn consume_request(worker: &str, batch: Option<u32>, lease_ttl: Option<&str>) -> DurableSubscriptionConsumeRequest {
	DurableSubscriptionConsumeRequest {
		subscription: "app::feed".to_string(),
		worker: worker.to_string(),
		batch,
		lease_ttl: lease_ttl.map(str::to_string),
		format: WireFormat::Frames,
	}
}

fn acknowledge_request(consumer_id: &str) -> DurableSubscriptionAcknowledgeRequest {
	DurableSubscriptionAcknowledgeRequest {
		consumer_id: consumer_id.to_string(),
		accept: vec!["token".to_string()],
		release: Vec::new(),
		reject: Vec::new(),
	}
}

fn extend_request(consumer_id: &str, by: &str) -> DurableSubscriptionExtendRequest {
	DurableSubscriptionExtendRequest {
		consumer_id: consumer_id.to_string(),
		tokens: vec!["token".to_string()],
		by: by.to_string(),
	}
}

fn consume_reply(f: &Fixture, req: DurableSubscriptionConsumeRequest, with_service: bool) -> String {
	let (push_tx, _push_rx) = mpsc::unbounded_channel();
	let durable = with_service.then_some(&f.consumers);
	f.runtime
		.block_on(consume("7", req, f.identity, f.connection, durable, push_tx))
		.expect("a refused consume is a reply, not a failure")
}

fn assert_code(reply: &str, code: &str) {
	assert!(reply.contains(&format!("\"{code}\"")), "expected code {code} in the reply: {reply}");
	assert!(reply.contains("\"7\""), "the reply must carry the request id: {reply}");
}

#[test]
fn a_malformed_consumer_id_is_refused_on_acknowledge() {
	let f = fixture();

	for raw in ["", "1", "d-", "d-x", "d-1 ", "e-1", "d--1"] {
		let reply = f
			.runtime
			.block_on(acknowledge(
				"7",
				acknowledge_request(raw),
				f.identity,
				f.connection,
				Some(&f.consumers),
			))
			.expect("a refused acknowledge is a reply, not a failure");

		assert_code(&reply, "INVALID_DURABLE_CONSUMER_ID");
		assert!(
			reply.contains(&format!("invalid consumer id '{raw}'")),
			"the reply must quote the id: {reply}"
		);
	}
}

#[test]
fn a_malformed_consumer_id_is_refused_on_extend() {
	let f = fixture();

	let reply = f
		.runtime
		.block_on(extend("7", extend_request("consumer-1", "5s"), f.identity, f.connection, Some(&f.consumers)))
		.expect("a refused extend is a reply, not a failure");

	assert_code(&reply, "INVALID_DURABLE_CONSUMER_ID");
}

#[test]
fn one_malformed_consumer_id_refuses_the_whole_cancel() {
	let f = fixture();
	let req = DurableSubscriptionCancelRequest {
		consumer_ids: vec!["d-1".to_string(), "bogus".to_string()],
	};

	let reply = cancel("7", req, f.identity, f.connection, Some(&f.consumers));

	assert_code(&reply, "INVALID_DURABLE_CONSUMER_ID");
	assert!(reply.contains("invalid consumer id 'bogus'"), "the reply must quote the bad id: {reply}");
}

#[test]
fn a_lease_ttl_that_is_not_a_duration_is_refused() {
	let f = fixture();

	let reply = consume_reply(&f, consume_request("w1", None, Some("banana")), true);

	assert_code(&reply, "INVALID_REQUEST");
	assert!(reply.contains("invalid lease_ttl value 'banana'"), "the reply must name the field: {reply}");
}

#[test]
fn a_lease_ttl_of_zero_is_refused() {
	let f = fixture();

	let reply = consume_reply(&f, consume_request("w1", None, Some("0s")), true);

	assert_code(&reply, "INVALID_REQUEST");
	assert!(reply.contains("lease_ttl must be greater than zero"), "the reply must say why: {reply}");
}

#[test]
fn an_empty_worker_is_refused() {
	let f = fixture();

	let reply = consume_reply(&f, consume_request("", None, None), true);

	assert_code(&reply, "INVALID_REQUEST");
	assert!(reply.contains("worker must not be empty"), "the reply must say why: {reply}");
}

#[test]
fn a_batch_of_zero_is_refused() {
	let f = fixture();

	let reply = consume_reply(&f, consume_request("w1", Some(0), None), true);

	assert_code(&reply, "INVALID_REQUEST");
	assert!(reply.contains("batch must be greater than zero"), "the reply must say why: {reply}");
}

#[test]
fn an_extend_by_that_is_not_a_duration_is_refused() {
	let f = fixture();

	let reply = f
		.runtime
		.block_on(extend("7", extend_request("d-1", "soon"), f.identity, f.connection, Some(&f.consumers)))
		.expect("a refused extend is a reply, not a failure");

	assert_code(&reply, "INVALID_REQUEST");
	assert!(reply.contains("invalid by value 'soon'"), "the reply must name the field: {reply}");
}

#[test]
fn an_extend_by_of_zero_is_refused() {
	let f = fixture();

	let reply = f
		.runtime
		.block_on(extend("7", extend_request("d-1", "0s"), f.identity, f.connection, Some(&f.consumers)))
		.expect("a refused extend is a reply, not a failure");

	assert_code(&reply, "INVALID_REQUEST");
	assert!(reply.contains("by must be greater than zero"), "the reply must say why: {reply}");
}

#[test]
fn a_server_without_the_subsystem_reports_the_service_unavailable() {
	let f = fixture();

	let consumed = consume_reply(&f, consume_request("w1", None, None), false);
	let acknowledged = f
		.runtime
		.block_on(acknowledge("7", acknowledge_request("d-1"), f.identity, f.connection, None))
		.expect("a refused acknowledge is a reply, not a failure");
	let extended = f
		.runtime
		.block_on(extend("7", extend_request("d-1", "5s"), f.identity, f.connection, None))
		.expect("a refused extend is a reply, not a failure");
	let cancelled = cancel(
		"7",
		DurableSubscriptionCancelRequest {
			consumer_ids: vec!["d-1".to_string()],
		},
		f.identity,
		f.connection,
		None,
	);

	for reply in [consumed, acknowledged, extended, cancelled] {
		assert_code(&reply, "DURABLE_SUBSCRIPTION_SERVICE_UNAVAILABLE");
	}
}

#[test]
fn a_connection_without_an_identity_is_refused() {
	let f = fixture();
	let (push_tx, _push_rx) = mpsc::unbounded_channel();

	let consumed = f
		.runtime
		.block_on(consume(
			"7",
			consume_request("w1", None, None),
			None,
			f.connection,
			Some(&f.consumers),
			push_tx,
		))
		.expect("a refused consume is a reply, not a failure");
	let acknowledged = f
		.runtime
		.block_on(acknowledge("7", acknowledge_request("d-1"), None, f.connection, Some(&f.consumers)))
		.expect("a refused acknowledge is a reply, not a failure");
	let cancelled = cancel(
		"7",
		DurableSubscriptionCancelRequest {
			consumer_ids: vec!["d-1".to_string()],
		},
		None,
		f.connection,
		Some(&f.consumers),
	);

	for reply in [consumed, acknowledged, cancelled] {
		assert_code(&reply, "AUTH_REQUIRED");
	}
}

#[test]
fn an_unknown_subscription_is_refused_with_the_catalog_diagnostic() {
	let f = fixture();

	let reply = consume_reply(&f, consume_request("w1", None, None), true);

	assert!(reply.contains("CA_142"), "a missing subscription must surface CA_142: {reply}");
}
