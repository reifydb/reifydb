// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_testing_flow::rows::row_values;
use reifydb_value::{
	params::Params,
	value::Value,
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
	row_values(&frame.layout, &frame.rows, &frame.layout.columns()[column].name)[0].clone()
}
