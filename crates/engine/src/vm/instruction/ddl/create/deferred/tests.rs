// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::value_call::collect_batch;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::create_test_admin_transaction_with_internal_shape;
use reifydb_value::{
	params::Params,
	value::{Value, column_view::ColumnView},
};

use crate::vm::{Admin, executor::Executor};

#[test]
fn test_create_view() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction_with_internal_shape();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE NAMESPACE test_namespace",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE TABLE test_namespace::src { id: Int32 }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE DEFERRED VIEW test_namespace::test_view { id: Int32 } AS { FROM test_namespace::src }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];

	assert_eq!(value_at(frame, 0), Value::Uint64(16387));
	assert_eq!(value_at(frame, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("test_view".to_string()));
	assert_eq!(value_at(frame, 3), Value::Bool(true));

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE DEFERRED VIEW test_namespace::test_view { id: Int32 } AS { FROM test_namespace::src }",
			params: Params::default(),
		},
	);
	assert!(r.is_err());
	assert_eq!(r.error.unwrap().diagnostic().code, "CA_003");
}

#[test]
fn test_create_same_view_in_different_shape() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction_with_internal_shape();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE NAMESPACE test_namespace",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE NAMESPACE another_shape",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE TABLE test_namespace::src { id: Int32 }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE TABLE another_shape::src { id: Int32 }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE DEFERRED VIEW test_namespace::test_view { id: Int32 } AS { FROM test_namespace::src }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];

	assert_eq!(value_at(frame, 0), Value::Uint64(16388));
	assert_eq!(value_at(frame, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("test_view".to_string()));
	assert_eq!(value_at(frame, 3), Value::Bool(true));

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE DEFERRED VIEW another_shape::test_view { id: Int32 } AS { FROM another_shape::src }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Uint64(16389));
	assert_eq!(value_at(frame, 1), Value::Utf8("another_shape".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("test_view".to_string()));
	assert_eq!(value_at(frame, 3), Value::Bool(true));
}

fn value_at(frame: &Frame, column: usize) -> Value {
	ColumnView::try_from((Box::leak(Box::new(batch_from_frame(&frame))).column(column), Box::leak(Box::new(batch_from_frame(&frame))).schema_ref().field(column))).unwrap().get_value(0)
}

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}
