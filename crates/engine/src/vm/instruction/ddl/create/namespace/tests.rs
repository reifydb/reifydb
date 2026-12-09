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
fn test_create_namespace() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE NAMESPACE my_shape",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];

	assert_eq!(value_at(frame, 0), Value::Uint64(16385));
	assert_eq!(value_at(frame, 1), Value::Utf8("my_shape".to_string()));
	assert_eq!(value_at(frame, 2), Value::Bool(true));

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE NAMESPACE IF NOT EXISTS my_shape",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Uint64(16385));
	assert_eq!(value_at(frame, 1), Value::Utf8("my_shape".to_string()));
	assert_eq!(value_at(frame, 2), Value::Bool(false));

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE NAMESPACE my_shape",
			params: Params::default(),
		},
	);
	assert!(r.is_err());
	assert_eq!(r.error.unwrap().diagnostic().code, "CA_001");
}

fn value_at(frame: &Frame, column: usize) -> Value {
	ColumnView::try_from((Box::leak(Box::new(batch_from_frame(&frame))).column(column), Box::leak(Box::new(batch_from_frame(&frame))).schema_ref().field(column))).unwrap().get_value(0)
}

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}
