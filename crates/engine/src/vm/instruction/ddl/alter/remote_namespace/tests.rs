// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::value_call::collect_batch;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::{
	params::Params,
	value::{Value, column_view::ColumnView},
};

use crate::vm::{Admin, executor::Executor};

#[test]
fn test_alter_remote_namespace() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE REMOTE NAMESPACE remote_ns WITH { grpc: 'localhost:50051' }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "ALTER REMOTE NAMESPACE remote_ns WITH { grpc: 'newhost:50051' }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];

	assert_eq!(value_at(frame, 0), Value::Utf8("remote_ns".to_string()));
	assert_eq!(value_at(frame, 1), Value::Bool(true));
}

fn value_at(frame: &Frame, column: usize) -> Value {
	ColumnView::try_from((Box::leak(Box::new(batch_from_frame(&frame))).column(column), Box::leak(Box::new(batch_from_frame(&frame))).schema_ref().field(column))).unwrap().get_value(0)
}

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}
