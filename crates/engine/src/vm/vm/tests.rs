// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::result_set::ResultSet;
use reifydb_model::interface::catalog::policy::SessionOp;
use reifydb_policy::inject_from_policies;
use reifydb_rql_compiler::compiler::CompilationResult;
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_rql_plan::instruction::Instruction;
use reifydb_testing::{
	engine::{TestEngine, create_test_admin_transaction},
	flow::rows::typed_columns,
};
use reifydb_transaction::transaction::{TestTransaction, Transaction, deny_default::DenyDefault};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, identity::IdentityId},
};

use crate::vm::{
	services::Services,
	vm::{Vm, frame::CallKind, suspend::Outcome},
	volcano::query::tests::pending::{pause_every, pauses},
};

fn column(result_sets: &[ResultSet], name: &str) -> Value {
	let result_set = result_sets.last().expect("script must emit a result set");
	let (_, _, values) = typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("column {name} missing"));
	values[0].clone()
}

fn run_script(services: &Arc<Services>, tx: &mut Transaction<'_>, vm: &mut Vm, rql: &str) -> Result<(), ValueError> {
	let mut result = Vec::new();
	match services.compiler.compile(tx, rql, inject_from_policies)? {
		CompilationResult::Ready(units) => {
			for unit in units.iter() {
				vm.ip = 0;
				vm.run(services, tx, &unit.instructions, &mut result)?.expect_done();
			}
		}
		CompilationResult::Incremental(mut state) => {
			while let Some(unit) = services.compiler.compile_next(tx, &mut state, &inject_from_policies)? {
				vm.ip = 0;
				vm.run(services, tx, &unit.instructions, &mut result)?.expect_done();
			}
		}
	}
	Ok(())
}

fn run_paused(
	services: &Arc<Services>,
	tx: &mut Transaction<'_>,
	vm: &mut Vm,
	rql: &str,
	mut on_pause: impl FnMut(&mut Vm, &mut Transaction<'_>),
) -> Result<Vec<ResultSet>, ValueError> {
	let mut result = Vec::new();
	let CompilationResult::Ready(units) = services.compiler.compile(tx, rql, inject_from_policies)? else {
		panic!("script must compile at once");
	};
	for unit in units.iter() {
		vm.ip = 0;
		let mut outcome = vm.run(services, tx, &unit.instructions, &mut result)?;
		while let Outcome::Paused(_) = outcome {
			// A paused instruction must still sit at ip, otherwise resume would skip or repeat work.
			let top = vm.frames.last().expect("a paused run keeps its frames");
			assert!(is_resumable(&top.body[vm.ip]), "paused at a non-resumable instruction");
			assert!(vm.suspended.is_some(), "a pause must keep its suspended work");
			let (ip, depth) = (vm.ip, vm.frames.len());
			on_pause(vm, tx);
			assert_eq!((vm.ip, vm.frames.len()), (ip, depth), "nothing may move the paused frames");
			outcome = vm.resume(services, tx, &mut result)?;
		}
		assert!(vm.suspended.is_none(), "a finished run must leave no suspended work");
	}
	Ok(result)
}

fn is_resumable(instruction: &Instruction) -> bool {
	matches!(
		instruction,
		Instruction::Query(_)
			| Instruction::EvalScalar(_)
			| Instruction::InsertTable(_)
			| Instruction::Update(_)
			| Instruction::Delete(_)
	)
}

fn new_vm(services: &Arc<Services>) -> Vm {
	Vm::from_services(SymbolTable::new(), services, Arc::new(Params::None), IdentityId::root())
}

fn row_count(services: &Arc<Services>, tx: &mut Transaction<'_>, rql: &str) -> usize {
	let mut vm = new_vm(services);
	let result_sets = run_paused(services, tx, &mut vm, rql, |_, _| {}).expect("count query must run");
	result_sets.last().map(|result_set| result_set.rows.len()).unwrap_or(0)
}

#[test]
fn a_caught_migration_failure_writes_no_applied_event() {
	// An event written before the body finished would mark the migration applied, so the rollback would find it.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE m");
	t.admin("CREATE TABLE m::strict { n: int32 }");
	t.admin("CREATE MIGRATION '001_bad' { INSERT m::strict [{ n: \"not a number\" }] }");
	let result_sets = t.admin("ASSERT ERROR { MIGRATE }; ROLLBACK MIGRATION");
	assert_eq!(column(&result_sets, "migrations_rolled_back"), Value::Uint32(0));
	let err = t.admin_err("MIGRATE");
	// The failed body must leave the migration pending, otherwise MIGRATE would apply nothing and succeed.
	assert!(err.contains("failed to cast to Int32"), "got: {err}");
}

#[test]
fn a_migration_writes_its_event_only_after_its_whole_body_ran() {
	// The event must follow the last unit, otherwise a rollback could see an applied migration whose rows are
	// missing.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE m");
	t.admin("CREATE TABLE m::rows { n: int32 }");
	t.admin(
		"CREATE MIGRATION '001_two_units' { INSERT m::rows [{ n: 1 }]; INSERT m::rows [{ n: 2 }] } ROLLBACK { DELETE m::rows FILTER { n > 0 } }",
	);
	let result_sets = t.admin("MIGRATE");
	assert_eq!(column(&result_sets, "migrations_applied"), Value::Uint32(1));
	assert_eq!(TestEngine::row_count(&t.query("FROM m::rows")), 2);
	let result_sets = t.admin("ROLLBACK MIGRATION");
	assert_eq!(column(&result_sets, "migrations_rolled_back"), Value::Uint32(1));
	assert_eq!(TestEngine::row_count(&t.query("FROM m::rows")), 0);
}

#[test]
fn an_assert_error_block_that_succeeds_still_fails_the_statement() {
	// A block that was expected to fail but did not must never pass silently.
	let t = TestEngine::new();
	let err = t.command_err("ASSERT ERROR { MAP { a: 1 } }");
	assert!(err.contains("expected error but block succeeded"), "got: {err}");
}

#[test]
fn an_outer_assert_error_catches_an_inner_assert_that_got_no_error() {
	// The inner failure is raised after its frame is gone, so only the outer frame may catch it.
	let t = TestEngine::new();
	let result_sets = t.command("ASSERT ERROR { ASSERT ERROR { MAP { a: 1 } } }; MAP { after: 3 }");
	assert_eq!(column(&result_sets, "after"), Value::Int8(3));
}

#[test]
fn a_caught_handler_function_error_restores_scope_identity_and_depth() {
	// Without unwinding through the dispatch frame the handler scope, identity and dispatch depth would leak.
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let mut tx = Transaction::Admin(&mut txn);
	let mut vm = Vm::from_services(SymbolTable::new(), &services, Arc::new(Params::None), IdentityId::root());
	run_script(
		&services,
		&mut tx,
		&mut vm,
		"CREATE NAMESPACE ns; \
		 CREATE EVENT ns::ev { Bad { id: int32 } }; \
		 CREATE HANDLER ns::on_bad ON ns::ev::Bad { let $f = ($v) { no_such_function($v) }; $f($event_id) }",
	)
	.expect("setup must succeed");
	let caller = tx.context().with_current(IdentityId::system());
	tx.set_context(caller);
	let scope_depth = vm.symbols.scope_depth();
	run_script(
		&services,
		&mut tx,
		&mut vm,
		"LET $event_id = 7; ASSERT ERROR { DISPATCH ns::ev::Bad { id: 1 } }; LET $next = $event_id",
	)
	.expect("the handler error must be caught by the assert block");
	assert_eq!(tx.context().identity.current, IdentityId::system());
	assert_eq!(vm.symbols.scope_depth(), scope_depth);
	assert_eq!(vm.dispatch_depth, 0);
	assert!(vm.frames.is_empty());
	// The next statement must read the caller binding, never the handler's event field.
	let next = vm.symbols.get("next").expect("next must be bound");
	assert_eq!(format!("{next:?}"), format!("{:?}", vm.symbols.get("event_id").expect("event_id bound")));
}

#[test]
fn a_migration_inside_a_test_transaction_runs_its_body_as_admin() {
	// The body must see the admin transaction, otherwise its dispatches land in the test capture.
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let mut vm = Vm::from_services(SymbolTable::new(), &services, Arc::new(Params::None), IdentityId::root());
	run_script(
		&services,
		&mut Transaction::Admin(&mut txn),
		&mut vm,
		"CREATE NAMESPACE ns; \
		 CREATE TABLE ns::audit { id: int32 }; \
		 CREATE EVENT ns::ev { Hit { id: int32 } }; \
		 CREATE HANDLER ns::on_hit ON ns::ev::Hit { INSERT ns::audit [{ id: $event_id }] }; \
		 CREATE MIGRATION '001_dispatch' { DISPATCH ns::ev::Hit { id: 1 } }",
	)
	.expect("setup must succeed");
	let mut events = Vec::new();
	let mut invocations = Vec::new();
	let mut event_seq = 0;
	let mut handler_seq = 0;
	let test = TestTransaction::new(
		&mut txn,
		&mut events,
		&mut invocations,
		&mut event_seq,
		&mut handler_seq,
		SessionOp::Admin,
		DenyDefault::new(true),
	);
	let mut tx = Transaction::Test(Box::new(test));
	run_script(&services, &mut tx, &mut vm, "MIGRATE; DISPATCH ns::ev::Hit { id: 2 }")
		.expect("migrate and dispatch must succeed");
	drop(tx);
	// Only the dispatch outside the migration body may be captured, so exactly one event and one handler run.
	assert_eq!(events.len(), 1);
	assert_eq!(invocations.len(), 1);
}

#[test]
fn a_query_in_a_function_in_a_procedure_resumes_in_place_to_the_same_frames() {
	// Resume must continue the nested frames where they paused, otherwise the result differs from an unpaused run.
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let mut tx = Transaction::Admin(&mut txn);
	let mut vm = new_vm(&services);
	run_script(
		&services,
		&mut tx,
		&mut vm,
		"CREATE NAMESPACE ns; \
		 CREATE TABLE ns::t { n: int32 }; \
		 INSERT ns::t [{ n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }, { n: 5 }]; \
		 CREATE PROCEDURE ns::p { k: int32 } AS { let $f = ($m) { FROM ns::t | map { v: n * $m } }; $f($k) }",
	)
	.expect("setup must succeed");
	let script = "CALL ns::p(10)";
	let unpaused = run_paused(&services, &mut tx, &mut new_vm(&services), script, |_, _| {}).expect("runs");
	let _pause = pause_every(2);
	let mut nested = 0;
	let paused = run_paused(&services, &mut tx, &mut vm, script, |vm, _| {
		if vm.frames.iter().any(|frame| matches!(frame.kind, CallKind::Function { .. }))
			&& vm.frames.iter().any(|frame| matches!(frame.kind, CallKind::Procedure { .. }))
		{
			nested += 1;
		}
	})
	.expect("paused run must finish");
	// Several pauses must land inside the function frame, or the test proves nothing about nested resume.
	assert!(nested >= 3, "only {nested} pauses inside the nested call");
	assert_eq!(paused, unpaused);
	assert_eq!(paused.last().expect("rows emitted").rows.len(), 5);
	assert!(vm.frames.is_empty());
}

#[test]
fn an_insert_from_a_paused_query_writes_exactly_once_after_the_last_resume() {
	// A write before the input is drained would store a partial row set; a write per resume would store copies.
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let mut tx = Transaction::Admin(&mut txn);
	let mut vm = new_vm(&services);
	run_script(
		&services,
		&mut tx,
		&mut vm,
		"CREATE NAMESPACE ns; \
		 CREATE TABLE ns::src { n: int32 }; \
		 CREATE TABLE ns::dst { n: int32 }; \
		 INSERT ns::src [{ n: 1 }, { n: 2 }, { n: 3 }, { n: 4 }, { n: 5 }]",
	)
	.expect("setup must succeed");
	let mut guard = Some(pause_every(2));
	let mut seen = 0;
	run_paused(&services, &mut tx, &mut vm, "INSERT ns::dst FROM ns::src", |_, tx| {
		seen += 1;
		guard = None;
		assert_eq!(row_count(&services, tx, "FROM ns::dst"), 0, "no row may be written while the input pauses");
		guard = Some(pause_every(2));
	})
	.expect("insert must finish");
	drop(guard);
	assert!(seen >= 3, "the input paused only {seen} times");
	assert_eq!(row_count(&services, &mut tx, "FROM ns::dst"), 5);
}

#[test]
fn a_pause_inside_assert_error_still_lets_the_later_error_be_caught() {
	// A pause is not an error: the assert frame must survive it and still catch the body error after resume.
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let mut tx = Transaction::Admin(&mut txn);
	let mut vm = new_vm(&services);
	run_script(
		&services,
		&mut tx,
		&mut vm,
		"CREATE NAMESPACE ns; \
		 CREATE TABLE ns::t { n: int32 }; \
		 CREATE TABLE ns::strict { n: int32 }; \
		 INSERT ns::t [{ n: 1 }, { n: 2 }, { n: 3 }]",
	)
	.expect("setup must succeed");
	let scope_depth = vm.symbols.scope_depth();
	let _pause = pause_every(1);
	let mut in_assert = 0;
	let result_sets = run_paused(
		&services,
		&mut tx,
		&mut vm,
		"LET $before = 1; \
		 ASSERT ERROR { LET $rows = FROM ns::t; INSERT ns::strict [{ n: \"not a number\" }] }; \
		 MAP { after: 3 }",
		|vm, _| {
			if vm.frames.iter().any(|frame| matches!(frame.kind, CallKind::Assert(_))) {
				in_assert += 1;
			}
		},
	)
	.expect("the body error must be caught by the assert block");
	assert!(in_assert >= 2, "only {in_assert} pauses inside the assert body");
	assert!(pauses() >= in_assert);
	assert_eq!(column(&result_sets, "after"), Value::Int8(3));
	assert_eq!(vm.symbols.scope_depth(), scope_depth);
	assert!(vm.frames.is_empty());
}

#[test]
fn a_pause_inside_a_dispatch_handler_restores_depth_and_caller_context_after_resume() {
	// Resuming the handler must still pop the dispatch frame, otherwise depth and handler identity would leak.
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let mut tx = Transaction::Admin(&mut txn);
	let mut vm = new_vm(&services);
	run_script(
		&services,
		&mut tx,
		&mut vm,
		"CREATE NAMESPACE ns; \
		 CREATE TABLE ns::audit { id: int32 }; \
		 CREATE EVENT ns::ev { Hit { id: int32 } }; \
		 CREATE HANDLER ns::on_hit ON ns::ev::Hit { INSERT ns::audit [{ id: $event_id }]; FROM ns::audit }",
	)
	.expect("setup must succeed");
	let caller = tx.context().with_current(IdentityId::system());
	tx.set_context(caller);
	let _pause = pause_every(1);
	let mut in_handler = 0;
	run_paused(&services, &mut tx, &mut vm, "DISPATCH ns::ev::Hit { id: 1 }; LET $after = 1", |vm, _| {
		if vm.frames.iter().any(|frame| matches!(frame.kind, CallKind::Dispatch(_))) {
			assert_eq!(vm.dispatch_depth, 1, "the handler runs one dispatch deep");
			in_handler += 1;
		}
	})
	.expect("dispatch must finish");
	assert!(in_handler >= 2, "only {in_handler} pauses inside the handler body");
	assert_eq!(vm.dispatch_depth, 0);
	assert_eq!(tx.context().identity.current, IdentityId::system());
	assert!(vm.frames.is_empty());
	drop(_pause);
	assert_eq!(row_count(&services, &mut tx, "FROM ns::audit"), 1);
}

fn texts(result_sets: &[ResultSet], name: &str) -> Vec<String> {
	let result_set = result_sets.last().expect("query must emit a result set");
	let (_, _, values) = typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("column {name} missing"));
	values.iter().map(|value| value.to_string()).collect()
}

fn count_pauses(services: &Arc<Services>, tx: &mut Transaction<'_>, rql: &str) -> (Vec<ResultSet>, usize) {
	let mut count = 0;
	let result_sets = run_paused(services, tx, &mut new_vm(services), rql, |_, _| count += 1)
		.expect("paused run must finish");
	(result_sets, count)
}

fn setup_rows(services: &Arc<Services>, tx: &mut Transaction<'_>) {
	run_script(
		services,
		tx,
		&mut new_vm(services),
		"CREATE NAMESPACE ns; \
		 CREATE TABLE ns::t { id: int32, n: int32 }; \
		 CREATE TABLE ns::u { k: int32, w: int32 }; \
		 CREATE TABLE ns::log { tag: int32, n: int32 }; \
		 INSERT ns::t [{ id: 1, n: 1 }, { id: 2, n: 2 }, { id: 3, n: 3 }, { id: 4, n: 4 }, { id: 5, n: 5 }]; \
		 INSERT ns::u [{ k: 1, w: 10 }, { k: 2, w: 20 }, { k: 3, w: 30 }, { k: 4, w: 40 }, { k: 5, w: 50 }]",
	)
	.expect("setup must succeed");
}

#[test]
fn a_udf_body_query_paused_on_every_row_resumes_to_the_same_rows() {
	// A paused UDF body must resume on the same row, otherwise rows would be lost, repeated or reordered.
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let mut tx = Transaction::Admin(&mut txn);
	setup_rows(&services, &mut tx);
	let script = "UDF f ($x) { FROM ns::u | filter { k == $x } | map { w } }; \
		 FROM ns::t | sort { id: ASC } | map { id, v: f(n) }";
	let (unpaused, _) = count_pauses(&services, &mut tx, script);
	let _pause = pause_every(2);
	let (_, outer) = count_pauses(&services, &mut tx, "FROM ns::t | sort { id: ASC } | map { id, v: n * 10 }");
	let (paused, total) = count_pauses(&services, &mut tx, script);
	// Each of the five bodies pauses at least once, or the test never drives a pause through the UDF node.
	assert!(total >= outer + 5, "{total} pauses, {outer} from the outer plan alone");
	assert_eq!(paused, unpaused);
	assert_eq!(texts(&paused, "v"), ["10", "20", "30", "40", "50"]);
	assert_eq!(texts(&paused, "id"), ["1", "2", "3", "4", "5"]);
}

#[test]
fn a_pause_in_the_second_udf_call_of_a_row_resumes_that_call_and_never_reruns_the_first() {
	// Resume must restart at the paused call index, otherwise the first body would insert its log row twice.
	let services = Services::testing();
	let mut txn = create_test_admin_transaction();
	let mut tx = Transaction::Admin(&mut txn);
	setup_rows(&services, &mut tx);
	let script = "UDF f ($x: int32): int32 { INSERT ns::log [{ tag: 1, n: $x }]; RETURN $x + 1 }; \
		 UDF g ($x: int32): int32 { INSERT ns::log [{ tag: 2, n: $x }]; FROM ns::u | filter { k == $x } | map { w } }; \
		 FROM ns::t | sort { id: ASC } | map { id, a: f(n), b: g(n) }";
	let guard = pause_every(1);
	let (_, outer) = count_pauses(&services, &mut tx, "FROM ns::t | sort { id: ASC } | map { id, a: n, b: n }");
	let (paused, total) = count_pauses(&services, &mut tx, script);
	drop(guard);
	// Two bodies per row pause at least three times together, so pauses land in the second call too.
	assert!(total >= outer + 15, "{total} pauses, {outer} from the outer plan alone");
	assert_eq!(texts(&paused, "a"), ["2", "3", "4", "5", "6"]);
	assert_eq!(texts(&paused, "b"), ["10", "20", "30", "40", "50"]);
	// A rerun body would write a second log row for its tag, so each tag must hold exactly one row per input row.
	assert_eq!(row_count(&services, &mut tx, "FROM ns::log | filter { tag == 1 }"), 5);
	assert_eq!(row_count(&services, &mut tx, "FROM ns::log | filter { tag == 2 }"), 5);
}
