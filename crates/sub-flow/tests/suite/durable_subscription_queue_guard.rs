// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	result_set::ResultSet,
	row::view::{RowOverlayIndex, RowSlot},
};
use reifydb_model::interface::catalog::{
	id::object::NamespaceId,
	queue::{AttemptOutcome, Queue},
};
use reifydb_routine::procedure::queue::{
	ack::settle_items, claim::claim_items, extend::extend_leases, token::ClaimToken,
};
use reifydb_routine_abi::output::ProcedureOutput;
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::Diagnostic,
	fragment::Fragment,
	params::Params,
	value::{Value, duration::Duration, identity::IdentityId, queue::claim_count::ClaimCount},
};

const TIMEOUT: Duration = Duration::from_seconds_const(10);
const LEASE: Duration = Duration::from_seconds_const(30);
const DURABLE_QUEUE: &str = "system::subscription::queue::ds_1";
const REFUSED: &str = "queue access refused: queue `system::subscription::queue::ds_1` is the queue of durable subscription `test::feed`";

fn setup() -> TestDb {
	// Two source rows, so the durable queue holds two items before any test body runs.
	let db = TestDb::builder().running_clock().lifecycle_auto().with_flow(|f| f).memory();
	db.admin("create namespace test");
	db.admin("create table test::src { id: int32, kind: utf8 } with { time: processing }");
	db.admin("create queue test::jobs { id: int32 } with { fifo: {} }");
	db.command("insert test::src [{ id: 1, kind: 'a' }, { id: 2, kind: 'b' }]");
	db.admin("create durable subscription test::feed { id: int32, kind: utf8 } as { from test::src }");
	assert_eq!(
		db.await_row_count_advancing(&format!("from {DURABLE_QUEUE}"), 2, TIMEOUT),
		2,
		"the flow must fill the queue"
	);
	db.await_all_flows_advancing(TIMEOUT);
	db
}

fn durable_queue(db: &TestDb) -> Queue {
	let engine = db.engine();
	let mut query = engine.begin_query(IdentityId::root()).unwrap();
	let mut queues = engine
		.catalog()
		.list_queues_in_namespace(&mut Transaction::Query(&mut query), NamespaceId::SYSTEM_SUBSCRIPTION_QUEUE)
		.unwrap();
	assert_eq!(queues.len(), 1, "exactly one durable subscription exists");
	queues.remove(0)
}

fn values_of(output: &ProcedureOutput, column: &str) -> Vec<Value> {
	let index = output
		.columns
		.iter()
		.position(|(name, _)| name == column)
		.unwrap_or_else(|| panic!("a queue fn must answer with a {column} column"));
	let slot = RowSlot::Overlay(RowOverlayIndex::try_from(index).unwrap());
	output.rows.iter().map(|row| row.value(slot)).collect()
}

fn tokens_of(output: &ProcedureOutput) -> Vec<String> {
	values_of(output, "token")
		.into_iter()
		.map(|value| match value {
			Value::Utf8(token) => token,
			other => panic!("tokens must be Utf8, got {other:?}"),
		})
		.collect()
}

fn claim_directly(db: &TestDb, count: u32) -> Vec<String> {
	// The path of the durable consumer loop: the plain fn, no CALL, no guard.
	let engine = db.engine();
	let queue = durable_queue(db);
	let mut command = engine.begin_command(IdentityId::root()).unwrap();
	let batch = claim_items(
		&engine.catalog(),
		&mut Transaction::Command(&mut command),
		engine.clock().now(),
		&queue,
		"loop",
		ClaimCount::new(count),
		LEASE,
	)
	.unwrap();
	command.commit().unwrap();
	tokens_of(&batch)
}

fn settle_directly(db: &TestDb, raw_token: &str, outcome: AttemptOutcome) -> (String, u64) {
	let engine = db.engine();
	let queue = durable_queue(db);
	let token = ClaimToken::parse("test", &Fragment::None, raw_token).unwrap();
	let mut command = engine.begin_command(IdentityId::root()).unwrap();
	let batch = settle_items(
		&mut Transaction::Command(&mut command),
		engine.clock().now(),
		&queue,
		&token,
		outcome,
		None,
	)
	.unwrap();
	command.commit().unwrap();
	match (values_of(&batch, "status").remove(0), values_of(&batch, "item").remove(0)) {
		(Value::Utf8(status), Value::Uint64(item)) => (status, item),
		other => panic!("a settle must answer a Utf8 status and a Uint64 item, got {other:?}"),
	}
}

fn refused_as(db: &TestDb, identity: IdentityId, rql: &str) -> Diagnostic {
	let result = db.engine().command_as(identity, rql, Params::None);
	result.error.unwrap_or_else(|| panic!("must be refused: {rql}")).diagnostic()
}

fn assert_queue_access_refused(error: &Diagnostic, rql: &str) {
	assert_eq!(error.code, "DSUBS_002", "{rql}: {}", error.message);
	assert_eq!(error.message, REFUSED, "{rql}");
	assert_eq!(error.help.as_deref(), Some("the queue is consumed through its durable subscription"), "{rql}");
}

fn utf8(result_sets: &[ResultSet], column: &str) -> String {
	match result_sets[0].column(column).unwrap().next().unwrap() {
		Value::Utf8(text) => text,
		other => panic!("{column} must be Utf8, got {other:?}"),
	}
}

#[test]
fn claim_on_a_durable_queue_is_refused_even_for_root_and_system() {
	// A direct claim would lease items past the consumer loop; no identity may bypass that.
	let db = setup();
	let rql = format!(r#"call queue::claim("w1", "{DURABLE_QUEUE}", 2, duration::seconds(30))"#);

	for identity in [IdentityId::root(), IdentityId::system()] {
		assert_queue_access_refused(&refused_as(&db, identity, &rql), &rql);
	}

	assert_eq!(claim_directly(&db, 2).len(), 2, "a refused claim must lease nothing");
}

#[test]
fn settling_or_extending_with_a_durable_token_is_refused() {
	// A raw ack, fail, kill or extend would settle an item behind the loop that tracks its batch.
	let db = setup();
	let token = claim_directly(&db, 1).remove(0);

	for rql in [
		format!(r#"call queue::ack("{token}")"#),
		format!(r#"call queue::fail("{token}", "boom")"#),
		format!(r#"call queue::kill("{token}", "boom")"#),
		format!(r#"call queue::extend("{token}", duration::seconds(60))"#),
	] {
		for identity in [IdentityId::root(), IdentityId::system()] {
			assert_queue_access_refused(&refused_as(&db, identity, &rql), &rql);
		}
	}

	let (status, _) = settle_directly(&db, &token, AttemptOutcome::Ok);
	assert_eq!(status, "ok", "the refused calls must leave the lease live for the loop to settle");
}

#[test]
fn the_plain_fns_still_claim_settle_and_extend_on_a_durable_queue() {
	// The consumer loop has no other way in; a guard inside the plain fns would stop every durable delivery.
	let db = setup();
	let engine = db.engine();

	let tokens = claim_directly(&db, 2);
	assert_eq!(tokens.len(), 2, "both queued changes must be claimed");

	let token = ClaimToken::parse("test", &Fragment::None, &tokens[0]).unwrap();
	let mut command = engine.begin_command(IdentityId::root()).unwrap();
	let extended = extend_leases(
		&mut Transaction::Command(&mut command),
		engine.clock().now(),
		&Fragment::None,
		&token,
		&tokens[0],
		Duration::from_seconds_const(60),
	)
	.unwrap();
	command.commit().unwrap();
	assert_eq!(extended.rows.len(), 1);

	for raw_token in &tokens {
		assert_eq!(settle_directly(&db, raw_token, AttemptOutcome::Ok).0, "ok");
	}
	assert!(claim_directly(&db, 2).is_empty(), "settled items must not be claimable again");
}

#[test]
fn replay_stays_open_on_a_durable_queue() {
	// Replay is the only way to bring a dead change back; refusing it would lose the change for good.
	let db = setup();
	let token = claim_directly(&db, 1).remove(0);
	let (status, item) = settle_directly(&db, &token, AttemptOutcome::Dead);
	assert_eq!(status, "ok");

	let result_sets = db.command(&format!(r#"call queue::replay("{DURABLE_QUEUE}", {item})"#));

	assert_eq!(result_sets[0].row_count(), 1);
	let replayed = ClaimToken::parse("test", &Fragment::None, &token).unwrap();
	let again: Vec<ClaimToken> = claim_directly(&db, 2)
		.iter()
		.map(|raw_token| ClaimToken::parse("test", &Fragment::None, raw_token).unwrap())
		.collect();
	assert!(
		again.iter().any(|token| token.row == replayed.row && token.attempt == replayed.attempt + 1),
		"the replayed item must be claimable under a new attempt: {again:?}"
	);
}

#[test]
fn a_plain_queue_is_unaffected_by_the_guard() {
	// A guard that fires for every queue would break every worker; a durable subscription exists in this database.
	let db = setup();
	db.command("insert test::jobs [{ id: 1 }, { id: 2 }, { id: 3 }]");

	let claim = |worker: &str| {
		utf8(
			&db.command(&format!(
				r#"call queue::claim("{worker}", "test::jobs", 1, duration::seconds(30))"#
			)),
			"token",
		)
	};

	let first = claim("w1");
	db.command(&format!(r#"call queue::extend("{first}", duration::seconds(60))"#));
	assert_eq!(utf8(&db.command(&format!(r#"call queue::ack("{first}")"#)), "status"), "ok");

	let second = claim("w2");
	assert_eq!(utf8(&db.command(&format!(r#"call queue::fail("{second}", "boom")"#)), "status"), "ok");

	let third = claim("w3");
	assert_eq!(utf8(&db.command(&format!(r#"call queue::kill("{third}", "boom")"#)), "status"), "ok");
}

#[test]
fn extend_on_a_dropped_plain_queue_answers_queue_not_found() {
	// Without the lookup a dropped queue reads as a stale lease, and the worker cannot tell the queue is gone.
	let db = setup();
	db.command("insert test::jobs [{ id: 1 }]");
	let token = utf8(&db.command(r#"call queue::claim("w1", "test::jobs", 1, duration::seconds(30))"#), "token");
	db.admin("drop queue test::jobs");

	let extend = refused_as(
		&db,
		IdentityId::root(),
		&format!(r#"call queue::extend("{token}", duration::seconds(60))"#),
	);
	let ack = refused_as(&db, IdentityId::root(), &format!(r#"call queue::ack("{token}")"#));

	let extend_cause = extend.cause.expect("extend must carry the catalog error as its cause");
	let ack_cause = ack.cause.expect("ack must carry the catalog error as its cause");
	assert_eq!(extend_cause.code, "CA_096", "{}", extend_cause.message);
	assert_eq!(extend_cause.message, ack_cause.message, "extend must answer as ack does");
}
