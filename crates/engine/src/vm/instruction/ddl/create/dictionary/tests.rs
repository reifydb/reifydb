// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::{
	params::Params,
	value::{Value, column_view::ColumnView, frame::frame::Frame},
};

use crate::vm::{Admin, executor::Executor};

#[test]
fn test_create_dictionary() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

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
			rql: "CREATE DICTIONARY test_namespace::test_dictionary FOR Utf8 AS Uint4",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Uint64(16385));
	assert_eq!(value_at(frame, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("test_dictionary".to_string()));
	assert_eq!(value_at(frame, 3), Value::Boolean(true));

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE DICTIONARY IF NOT EXISTS test_namespace::test_dictionary FOR Utf8 AS Uint4",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Uint64(16385));
	assert_eq!(value_at(frame, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("test_dictionary".to_string()));
	assert_eq!(value_at(frame, 3), Value::Boolean(false));

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE DICTIONARY test_namespace::test_dictionary FOR Utf8 AS Uint4",
			params: Params::default(),
		},
	);
	assert!(r.is_err());
	assert_eq!(r.error.unwrap().diagnostic().code, "CA_108");
}

#[test]
fn test_create_same_dictionary_in_different_shape() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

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
			rql: "CREATE DICTIONARY test_namespace::test_dictionary FOR Utf8 AS Uint4",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Uint64(16385));
	assert_eq!(value_at(frame, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("test_dictionary".to_string()));
	assert_eq!(value_at(frame, 3), Value::Boolean(true));

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE DICTIONARY another_shape::test_dictionary FOR Utf8 AS Uint4",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Uint64(16386));
	assert_eq!(value_at(frame, 1), Value::Utf8("another_shape".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("test_dictionary".to_string()));
	assert_eq!(value_at(frame, 3), Value::Boolean(true));
}

fn value_at(frame: &Frame, column: usize) -> Value {
	ColumnView::try_from((frame.batch.column(column), frame.batch.schema_ref().field(column))).unwrap().get_value(0)
}
