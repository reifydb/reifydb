// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_core::interface::catalog::migration::MigrationAction;
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_test_harness::engine::TestEngine;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{params::Params, value::identity::IdentityId};

use super::MigrationFrame;
use crate::vm::{
	services::Services,
	vm::{Vm, frame::CallKind},
};

fn admin_required_message(action: MigrationAction) -> String {
	// Drives the frame directly because migrate and rollback both refuse a non-admin transaction before pushing it.
	let services = Services::testing();
	let engine = TestEngine::new();
	let mut txn = engine.inner().begin_command(IdentityId::root()).expect("command transaction begins");
	let mut tx = Transaction::Command(&mut txn);
	let mut vm = Vm::from_services(SymbolTable::new(), &services, Arc::new(Params::None), IdentityId::root());
	vm.push_body_frame(
		Arc::from(Vec::new()),
		CallKind::Migration(Box::new(MigrationFrame::new(Vec::new(), action))),
	);
	let Err(error) = vm.advance_migration(&services, &mut tx) else {
		panic!("a migration frame outside an admin transaction must fail");
	};
	assert_eq!(error.0.code, "ENG_009");
	error.0.message
}

#[test]
fn a_rollback_frame_outside_an_admin_transaction_names_rollback_migration() {
	// Naming MIGRATE for a rollback points the user at the wrong statement.
	assert_eq!(
		admin_required_message(MigrationAction::Rollback),
		"ROLLBACK MIGRATION requires an admin transaction"
	);
}

#[test]
fn a_migrate_frame_outside_an_admin_transaction_names_migrate() {
	// The rollback message must not leak onto a forward migration.
	assert_eq!(admin_required_message(MigrationAction::Applied), "MIGRATE requires an admin transaction");
}
