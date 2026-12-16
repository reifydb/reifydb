// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_testing_flow::rows::row_values;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{params::Params, value::Value};

use crate::vm::executor::Executor;

#[test]
fn test_alter_remote_namespace() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE REMOTE NAMESPACE remote_ns WITH { grpc: 'localhost:50051' }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"ALTER REMOTE NAMESPACE remote_ns WITH { grpc: 'newhost:50051' }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];

	assert_eq!(value_at(frame, 0), Value::Utf8("remote_ns".to_string()));
	assert_eq!(value_at(frame, 1), Value::Bool(true));
}

fn value_at(frame: &Frame, column: usize) -> Value {
	row_values(&frame.layout, &frame.rows, &frame.layout.columns()[column].name)[0].clone()
}
