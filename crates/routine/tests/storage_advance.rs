// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use std::{collections::HashMap, sync::Arc};

use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb_catalog::bootstrap::bootstrap_system_objects;
use reifydb_core::event::EventBus;
use reifydb_routine::procedure::storage::advance::StorageAdvanceProcedure;
use reifydb_routine_abi::{Routine, context::ProcedureContext, error::RoutineError, value_call::procedure_batch};
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::transaction::{Transaction, command::CommandTransaction};
use reifydb_value::{
	fragment::Fragment,
	params::Params,
	value::{Value, datetime::DateTime, identity::IdentityId, system_columns::column_view},
};

fn bootstrapped() -> TestEngine {
	let t = TestEngine::new();
	let services = t.inner().services();
	let eventbus: EventBus = services.ioc.resolve::<EventBus>().expect("EventBus must be in TestEngine IoC");
	bootstrap_system_objects(
		t.inner().multi(),
		t.inner().single(),
		services.catalog.cache(),
		&eventbus,
		&services.runtime_context,
	)
	.expect("bootstrap must succeed");
	t
}

fn asserted(t: &TestEngine) -> Vec<(u64, String)> {
	let frames = t.query("from system::source::completeness");
	let Some(frame) = frames.first() else {
		return vec![];
	};
	let objects = frame_column(&frame, "object_id").unwrap().expect("object_id column");
	let instants = frame_column(&frame, "complete_through").unwrap().expect("complete_through column");

	let mut rows: Vec<(u64, String)> = (0..objects.len())
		.filter_map(|row| match (objects.get_value(row), instants.get_value(row)) {
			(Value::Uint64(object), Value::DateTime(at)) => Some((object, at.to_string())),
			_ => None,
		})
		.collect();
	rows.sort();
	rows
}

fn object_id(t: &TestEngine, name: &str) -> u64 {
	let frames = t.query(&format!("from system::tables filter {{ name == '{name}' }}"));
	let frame = frames.first().expect("system::tables frame");
	let ids = frame_column(&frame, "id").unwrap().expect("id column");
	match ids.get_value(0) {
		Value::Uint64(id) => id,
		other => panic!("table '{name}' has no numeric id: {other:?}"),
	}
}

fn at(instant: &str) -> String {
	format!("{instant}.000000000Z")
}

fn assert_through(t: &TestEngine, objects: &str, instant: &str) -> Vec<Frame> {
	t.command(&format!("call storage::advance({objects}, cast('{instant}Z', datetime))"))
}

fn assert_through_err(t: &TestEngine, objects: &str, instant: &str) -> String {
	t.command_err(&format!("call storage::advance({objects}, cast('{instant}Z', datetime))"))
}

fn run_directly(t: &TestEngine, identity: IdentityId, args: Vec<Value>) -> Result<RecordBatch, RoutineError> {
	let services = t.inner().services();
	let catalog = services.catalog.clone();
	let params = Params::from(args);
	let mut txn = t.inner().begin_command(identity).expect("command transaction");
	let mut tx = Transaction::Command(&mut txn);
	let mut ctx = ProcedureContext {
		fragment: Fragment::internal("storage::advance"),
		identity,
		row_count: 1,
		runtime_context: &services.runtime_context,
		tx: &mut tx,
		params: &params,
		catalog: &catalog,
		routines: &services.routines,
		ioc: &services.ioc,
	};
	let procedure = StorageAdvanceProcedure::new();
	let output = procedure.execute(&mut ctx, &[])?;
	procedure_batch(&procedure, output)
}

#[test]
fn an_identifier_argument_resolves_to_the_object_it_names() {
	// Without name parsing the argument is a column reference in a rowless context and evaluates to none.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");
	let trades = object_id(&t, "trades");

	assert_through(&t, "app::trades", "2026-08-07T10:00:00");

	assert_eq!(
		asserted(&t),
		vec![(trades, at("2026-08-07T10:00:00"))],
		"the assertion must land against the id the identifier names"
	);
}

#[test]
fn a_hyphenated_object_name_resolves() {
	// Hyphens lex as Minus, so without hyphen-aware parsing the name stops at its first segment.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::`trade-event` { id: int32 }");
	let event = object_id(&t, "trade-event");

	assert_through(&t, "app::trade-event", "2026-08-07T10:00:00");

	assert_eq!(
		asserted(&t),
		vec![(event, at("2026-08-07T10:00:00"))],
		"a hyphenated name must resolve to the object it spells"
	);
}

#[test]
fn a_list_argument_asserts_every_object_it_names() {
	// A list that compiled to none would arrive as one missing value and silently assert nothing.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");
	t.admin("CREATE TABLE app::quotes { id: int32 }");
	let trades = object_id(&t, "trades");
	let quotes = object_id(&t, "quotes");

	assert_through(&t, "[app::trades, app::quotes]", "2026-08-07T10:00:00");

	let mut expected = vec![(trades, at("2026-08-07T10:00:00")), (quotes, at("2026-08-07T10:00:00"))];
	expected.sort();
	assert_eq!(asserted(&t), expected, "every named object must be asserted, not just the first");
}

#[test]
fn a_namespace_argument_expands_to_its_objects() {
	// Expansion must stop at the namespace boundary; otherwise an unrelated source is advanced too.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");
	t.admin("CREATE TABLE app::quotes { id: int32 }");
	t.admin("CREATE NAMESPACE other");
	t.admin("CREATE TABLE other::untouched { id: int32 }");
	let trades = object_id(&t, "trades");
	let quotes = object_id(&t, "quotes");

	assert_through(&t, "app", "2026-08-07T10:00:00");

	let mut expected = vec![(trades, at("2026-08-07T10:00:00")), (quotes, at("2026-08-07T10:00:00"))];
	expected.sort();
	assert_eq!(asserted(&t), expected, "expansion must cover the namespace's objects and no others");
}

#[test]
fn an_unknown_identifier_fails_the_whole_call() {
	// A partial assertion advances some sources and leaves the rest pinned, hiding the stall it causes.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");

	let err = assert_through_err(&t, "[app::trades, app::typo]", "2026-08-07T10:00:00");

	assert!(err.contains("app::typo"), "the error must name the identifier that failed to resolve: {err}");
	assert_eq!(asserted(&t), vec![], "no object may be asserted when any identifier in the call is unknown");
}

#[test]
fn a_backwards_assertion_leaves_the_recorded_instant() {
	// A stale instant is accepted, but must never walk the record back below an already sealed window.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");
	let trades = object_id(&t, "trades");

	assert_through(&t, "app::trades", "2026-08-07T10:00:00");
	assert_through(&t, "app::trades", "2026-08-07T09:00:00");

	assert_eq!(
		asserted(&t),
		vec![(trades, at("2026-08-07T10:00:00"))],
		"a backwards assertion must not overwrite the recorded instant"
	);
}

#[test]
fn a_repeated_assertion_updates_in_place() {
	// One row per object is the fold's invariant; a second row makes the object assert twice in a version.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");
	let trades = object_id(&t, "trades");

	assert_through(&t, "app::trades", "2026-08-07T10:00:00");
	assert_through(&t, "app::trades", "2026-08-07T11:00:00");

	assert_eq!(
		asserted(&t),
		vec![(trades, at("2026-08-07T11:00:00"))],
		"a repeated assertion must replace the row rather than append a second one"
	);
}

#[test]
fn an_equal_assertion_is_not_a_regression() {
	// A source re-asserting its current position is idle, not wrong, and must not poison the caller.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");
	let trades = object_id(&t, "trades");

	assert_through(&t, "app::trades", "2026-08-07T10:00:00");
	assert_through(&t, "app::trades", "2026-08-07T10:00:00");

	assert_eq!(
		asserted(&t),
		vec![(trades, at("2026-08-07T10:00:00"))],
		"re-asserting the recorded instant must be accepted and leave one row"
	);
}

#[test]
fn the_ingestor_statement_shape_asserts_every_table_it_lists() {
	// The ingestor binds the instant as a parameter and lists hyphenated names together, a combination inline
	// literals never exercise.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE solana");
	t.admin("CREATE TABLE solana::`pump-trade` { id: int32 }");
	t.admin("CREATE TABLE solana::`raydium-swap` { id: int32 }");
	let pump = object_id(&t, "pump-trade");
	let raydium = object_id(&t, "raydium-swap");

	let instant = DateTime::from_epoch_secs(1_700_000_000).expect("datetime");
	let mut map = HashMap::with_capacity(1);
	map.insert("complete_through".to_string(), Value::DateTime(instant));

	let result = t.inner().command_as(
		IdentityId::system(),
		"call storage::advance([solana::pump-trade, solana::raydium-swap], $complete_through)",
		Params::Named(Arc::new(map)),
	);

	assert!(result.error.is_none(), "the ingestor's statement must execute: {:?}", result.error);
	let mut expected = vec![(pump, instant.to_string()), (raydium, instant.to_string())];
	expected.sort();
	assert_eq!(asserted(&t), expected, "a parameter-bound instant must land on every table in the list");
}

#[test]
fn an_unprivileged_identity_cannot_assert() {
	// Authority must come from the identity, never from whatever policy is granted on the procedure.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");

	let instant = DateTime::from_ymd_hms(2026, 8, 7, 10, 0, 0).expect("datetime");
	let result = run_directly(
		&t,
		IdentityId::anonymous(),
		vec![Value::Utf8("app::trades".to_string()), Value::DateTime(instant)],
	);

	let err = result.expect_err("an anonymous identity must not be able to assert completeness");
	assert!(
		format!("{err}").contains("privileged"),
		"the refusal must name the missing privilege rather than fail deep inside the write: {err}"
	);
	assert_eq!(asserted(&t), vec![], "a refused call must write nothing");
}

#[test]
fn a_privileged_identity_asserts_through_the_same_path() {
	// The guard must gate the caller and not the procedure, or no ingestor could ever assert.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");
	let trades = object_id(&t, "trades");

	let instant = DateTime::from_ymd_hms(2026, 8, 7, 10, 0, 0).expect("datetime");
	let columns = run_directly(
		&t,
		IdentityId::root(),
		vec![Value::Utf8("app::trades".to_string()), Value::DateTime(instant)],
	)
	.expect("a privileged identity must be able to assert completeness");

	let ids = column_view(&columns, "object_id").unwrap().expect("object_id column");
	assert_eq!(ids.get_value(0), Value::Uint64(trades), "the returned frame must name the asserted object");
}

fn advance_in(
	t: &TestEngine,
	txn: &mut CommandTransaction,
	object: &str,
	instant: DateTime,
) -> Result<RecordBatch, RoutineError> {
	let services = t.inner().services();
	let catalog = services.catalog.clone();
	let params = Params::from(vec![Value::Utf8(object.to_string()), Value::DateTime(instant)]);
	let mut tx = Transaction::Command(txn);
	let mut ctx = ProcedureContext {
		fragment: Fragment::internal("storage::advance"),
		identity: IdentityId::root(),
		row_count: 1,
		runtime_context: &services.runtime_context,
		tx: &mut tx,
		params: &params,
		catalog: &catalog,
		routines: &services.routines,
		ioc: &services.ioc,
	};
	let procedure = StorageAdvanceProcedure::new();
	let output = procedure.execute(&mut ctx, &[])?;
	procedure_batch(&procedure, output)
}

#[test]
fn concurrent_assertions_on_different_objects_both_commit() {
	// A read spanning the whole table makes the later commit fail with TXN_001 and panics the ingestor.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");
	t.admin("CREATE TABLE app::quotes { id: int32 }");
	let trades = object_id(&t, "trades");
	let quotes = object_id(&t, "quotes");
	assert_through(&t, "app::trades", "2026-08-07T09:00:00");
	assert_through(&t, "app::quotes", "2026-08-07T09:00:00");

	let instant = DateTime::from_ymd_hms(2026, 8, 7, 10, 0, 0).expect("datetime");
	let mut first = t.inner().begin_command(IdentityId::root()).expect("command transaction");
	let mut second = t.inner().begin_command(IdentityId::root()).expect("command transaction");
	advance_in(&t, &mut first, "app::trades", instant).expect("first assertion");
	advance_in(&t, &mut second, "app::quotes", instant).expect("second assertion");

	first.commit().expect("the first commit must succeed");
	second.commit().expect("an assertion on a different object must not conflict with a concurrent one");

	let mut expected = vec![(trades, instant.to_string()), (quotes, instant.to_string())];
	expected.sort();
	assert_eq!(asserted(&t), expected, "both concurrent assertions must land");
}

#[test]
fn concurrent_first_assertions_on_different_objects_both_commit() {
	// Two sources reporting for the first time at once must not collide on the insert path either.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");
	t.admin("CREATE TABLE app::quotes { id: int32 }");
	let trades = object_id(&t, "trades");
	let quotes = object_id(&t, "quotes");

	let instant = DateTime::from_ymd_hms(2026, 8, 7, 10, 0, 0).expect("datetime");
	let mut first = t.inner().begin_command(IdentityId::root()).expect("command transaction");
	let mut second = t.inner().begin_command(IdentityId::root()).expect("command transaction");
	advance_in(&t, &mut first, "app::trades", instant).expect("first assertion");
	advance_in(&t, &mut second, "app::quotes", instant).expect("second assertion");

	first.commit().expect("the first commit must succeed");
	second.commit().expect("a first assertion on a different object must not conflict with a concurrent one");

	let mut expected = vec![(trades, instant.to_string()), (quotes, instant.to_string())];
	expected.sort();
	assert_eq!(asserted(&t), expected, "both concurrent first assertions must land");
}

#[test]
fn concurrent_assertions_on_the_same_object_conflict() {
	// Two writers on one object must not both win, or the later commit silently drops the other's instant.
	let t = bootstrapped();
	t.admin("CREATE NAMESPACE app");
	t.admin("CREATE TABLE app::trades { id: int32 }");
	let trades = object_id(&t, "trades");
	assert_through(&t, "app::trades", "2026-08-07T09:00:00");

	let early = DateTime::from_ymd_hms(2026, 8, 7, 10, 0, 0).expect("datetime");
	let late = DateTime::from_ymd_hms(2026, 8, 7, 11, 0, 0).expect("datetime");
	let mut first = t.inner().begin_command(IdentityId::root()).expect("command transaction");
	let mut second = t.inner().begin_command(IdentityId::root()).expect("command transaction");
	advance_in(&t, &mut first, "app::trades", late).expect("first assertion");
	advance_in(&t, &mut second, "app::trades", early).expect("second assertion");

	first.commit().expect("the first commit must succeed");
	let err = second.commit().expect_err("a concurrent assertion on the same object must conflict");
	assert!(format!("{err:?}").contains("TXN_001"), "the refusal must be a transaction conflict: {err:?}");

	assert_eq!(asserted(&t), vec![(trades, late.to_string())], "the winning assertion must stand alone");
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
