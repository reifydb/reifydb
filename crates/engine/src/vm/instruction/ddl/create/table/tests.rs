// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::{
	params::Params,
	value::{Value, column_view::ColumnView, frame::frame::Frame},
};

use crate::vm::{Admin, executor::Executor};

#[test]
fn test_create_table() {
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
			rql: "CREATE TABLE test_namespace::test_table { id: Int4 }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Uint64(16385));
	assert_eq!(value_at(frame, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("test_table".to_string()));
	assert_eq!(value_at(frame, 3), Value::Boolean(true));

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE TABLE test_namespace::test_table { id: Int4 }",
			params: Params::default(),
		},
	);
	assert!(r.is_err());
	assert_eq!(r.error.unwrap().diagnostic().code, "CA_003");
}

#[test]
fn test_create_same_table_in_different_shape() {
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
			rql: "CREATE TABLE test_namespace::test_table { id: Int4 }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Uint64(16385));
	assert_eq!(value_at(frame, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("test_table".to_string()));
	assert_eq!(value_at(frame, 3), Value::Boolean(true));

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE TABLE another_shape::test_table { id: Int4 }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Uint64(16386));
	assert_eq!(value_at(frame, 1), Value::Utf8("another_shape".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("test_table".to_string()));
	assert_eq!(value_at(frame, 3), Value::Boolean(true));
}

#[test]
fn test_create_table_with_sumtype_column() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE NAMESPACE app",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE ENUM app::Object { Circle { radius: Float64 }, Rectangle { width: Float64, height: Float64 } }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE TABLE app::drawings { id: Int4, shape: app::Object }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Uint64(16386));
	assert_eq!(value_at(frame, 3), Value::Boolean(true));
}

#[test]
fn test_create_table_with_unit_sumtype_column() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE NAMESPACE app",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE ENUM app::Status { Active, Inactive, Pending }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE TABLE app::tasks { id: Int4, status: app::Status }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Uint64(16386));
	assert_eq!(value_at(frame, 3), Value::Boolean(true));
}

#[test]
fn test_insert_with_sumtype_name_and_fields() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE NAMESPACE app",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE ENUM app::Object { Circle { radius: Float64 }, Rectangle { width: Float64, height: Float64 } }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE TABLE app::drawings { id: Int4, shape: app::Object }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "INSERT app::drawings [{ id: 1, shape: 'circle', shape_circle_radius: 5.0 }]",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 2), Value::Uint64(1));
}

#[test]
fn test_insert_with_unit_sumtype_name() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE NAMESPACE app",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE ENUM app::Status { Active, Inactive, Pending }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE TABLE app::tasks { id: Int4, status: app::Status }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "INSERT app::tasks [{ id: 1, status: 'active' }]",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 2), Value::Uint64(1));
}

#[test]
fn test_filter_by_variant_name() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE NAMESPACE app",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE ENUM app::Object { Circle { radius: Float64 }, Rectangle { width: Float64, height: Float64 } }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE TABLE app::drawings { id: Int4, shape: app::Object }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "INSERT app::drawings [{ id: 1, shape: 'circle', shape_circle_radius: 5.0 }]",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "INSERT app::drawings [{ id: 2, shape: 'rectangle', shape_rectangle_width: 3.0, shape_rectangle_height: 4.0 }]",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "INSERT app::drawings [{ id: 3, shape: 'circle', shape_circle_radius: 10.0 }]",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "FROM app::drawings | FILTER shape == 'circle'",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	assert!(!r.is_empty());
	let frame = &r[0];
	let id_col = frame.try_column("id").expect("id column");
	assert_eq!(id_col.len(), 2);
	let mut ids: Vec<Value> = (0..2).map(|i| id_col.get_value(i)).collect();
	ids.sort_by_key(|v| match v {
		Value::Int4(n) => *n,
		_ => panic!("expected Int4"),
	});
	assert_eq!(ids, vec![Value::Int4(1), Value::Int4(3)]);
}

fn value_at(frame: &Frame, column: usize) -> Value {
	ColumnView::try_from((frame.batch.column(column), frame.batch.schema_ref().field(column))).unwrap().get_value(0)
}
