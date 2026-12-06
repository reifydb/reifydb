// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::{
		catalog::{id::object::ViewId, object::ObjectId},
		change::Diff,
	},
	value::batch::single_row,
};
use reifydb_flow::txn::Emit;
use reifydb_flow_sync::txn::{Changes, Lookup};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{params::Params, value::Value};

use super::FlowTransaction;
use crate::vm::{Admin, executor::Executor};

fn admin(executor: &Executor, txn: &mut AdminTransaction, rql: &str) {
	let r = executor.admin(
		txn,
		Admin {
			rql,
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{rql}: {e:?}");
	}
}

#[test]
fn an_emitted_view_diff_lands_after_the_cursor_and_moving_the_cursor_skips_it() {
	let executor = Executor::testing();
	let mut txn = create_test_admin_transaction();
	let mut sync = FlowTransaction {
		tx: Transaction::Admin(&mut txn),
		catalog: &executor.catalog,
		runtime_context: &executor.runtime_context,
	};
	let at = sync.cursor();
	let diff = Diff::insert(single_row([("id", Value::Int32(1))]).unwrap());
	sync.emit(ViewId(7), diff.clone()).unwrap();
	assert_eq!(sync.entries_from(at), vec![(ObjectId::view(ViewId(7)), diff)]);
	sync.set_cursor(at + 1);
	assert!(sync.entries_from(sync.cursor()).is_empty());
}

#[test]
fn a_transactional_view_created_in_the_same_txn_is_listed_and_a_deferred_one_is_not() {
	let executor = Executor::testing();
	let mut txn = create_test_admin_transaction();
	admin(&executor, &mut txn, "CREATE NAMESPACE ns");
	admin(&executor, &mut txn, "CREATE TABLE ns::src { id: int32 }");
	admin(&executor, &mut txn, "CREATE DEFERRED VIEW ns::d { id: int32 } AS { FROM ns::src }");
	admin(&executor, &mut txn, "CREATE TRANSACTIONAL VIEW ns::v { id: int32 } AS { FROM ns::src }");
	let mut sync = FlowTransaction {
		tx: Transaction::Admin(&mut txn),
		catalog: &executor.catalog,
		runtime_context: &executor.runtime_context,
	};
	let flows = sync.transactional_flows().unwrap();
	assert_eq!(flows.len(), 1, "only the transactional view's flow may be listed");
}
