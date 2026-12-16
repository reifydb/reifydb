// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::frame::Frame;
use reifydb_core::interface::catalog::policy::SessionOp;
use reifydb_evaluate::stack::SymbolTable;
use reifydb_rql::compiler::CompilationResult;
use reifydb_test_harness::engine::{TestEngine, create_test_admin_transaction};
use reifydb_testing_flow::rows::typed_columns;
use reifydb_transaction::transaction::{TestTransaction, Transaction, deny_default::DenyDefault};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{Value, identity::IdentityId},
};

use crate::vm::{services::Services, vm::Vm};

fn column(frames: &[Frame], name: &str) -> Value {
	let frame = frames.last().expect("script must emit a frame");
	let (_, _, values) = typed_columns(&frame.layout, &frame.rows)
		.into_iter()
		.find(|(column, _, _)| column == name)
		.unwrap_or_else(|| panic!("column {name} missing"));
	values[0].clone()
}

fn run_script(services: &Arc<Services>, tx: &mut Transaction<'_>, vm: &mut Vm, rql: &str) -> Result<(), ValueError> {
	let mut result = Vec::new();
	match services.compiler.compile(tx, rql)? {
		CompilationResult::Ready(units) => {
			for unit in units.iter() {
				vm.ip = 0;
				vm.run(services, tx, &unit.instructions, &mut result)?;
			}
		}
		CompilationResult::Incremental(mut state) => {
			while let Some(unit) = services.compiler.compile_next(tx, &mut state)? {
				vm.ip = 0;
				vm.run(services, tx, &unit.instructions, &mut result)?;
			}
		}
	}
	Ok(())
}

#[test]
fn a_caught_migration_failure_writes_no_applied_event() {
	// An event written before the body finished would mark the migration applied, so the rollback would find it.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE m");
	t.admin("CREATE TABLE m::strict { n: int32 }");
	t.admin("CREATE MIGRATION '001_bad' { INSERT m::strict [{ n: \"not a number\" }] }");
	let frames = t.admin("ASSERT ERROR { MIGRATE }; ROLLBACK MIGRATION");
	assert_eq!(column(&frames, "migrations_rolled_back"), Value::Uint32(0));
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
	let frames = t.admin("MIGRATE");
	assert_eq!(column(&frames, "migrations_applied"), Value::Uint32(1));
	assert_eq!(TestEngine::row_count(&t.query("FROM m::rows")), 2);
	let frames = t.admin("ROLLBACK MIGRATION");
	assert_eq!(column(&frames, "migrations_rolled_back"), Value::Uint32(1));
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
	let frames = t.command("ASSERT ERROR { ASSERT ERROR { MAP { a: 1 } } }; MAP { after: 3 }");
	assert_eq!(column(&frames, "after"), Value::Int8(3));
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
