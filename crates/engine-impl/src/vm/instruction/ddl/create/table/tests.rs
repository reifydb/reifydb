// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::create_test_admin_transaction, flow::rows::row_values};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{params::Params, value::Value};

use crate::vm::executor::Executor;

#[test]
fn test_create_table() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE test_namespace", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE test_namespace::test_table { id: Int32 }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Uint64(16385));
	assert_eq!(value_at(result_set, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("test_table".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Bool(true));

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE test_namespace::test_table { id: Int32 }",
		Params::default(),
	);
	assert!(r.is_err());
	assert_eq!(r.error.unwrap().diagnostic().code, "CA_003");
}

#[test]
fn test_create_same_table_in_different_shape() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE test_namespace", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE another_shape", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE test_namespace::test_table { id: Int32 }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Uint64(16385));
	assert_eq!(value_at(result_set, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("test_table".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Bool(true));

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE another_shape::test_table { id: Int32 }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Uint64(16386));
	assert_eq!(value_at(result_set, 1), Value::Utf8("another_shape".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("test_table".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Bool(true));
}

#[test]
fn test_create_table_with_sumtype_column() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE app", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE ENUM app::Object { Circle { radius: Float64 }, Rectangle { width: Float64, height: Float64 } }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE app::drawings { id: Int32, shape: app::Object }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Uint64(16386));
	assert_eq!(value_at(result_set, 3), Value::Bool(true));
}

#[test]
fn test_create_table_with_unit_sumtype_column() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE app", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE ENUM app::Status { Active, Inactive, Pending }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE app::tasks { id: Int32, status: app::Status }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Uint64(16386));
	assert_eq!(value_at(result_set, 3), Value::Bool(true));
}

#[test]
fn test_insert_with_sumtype_name_and_fields() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE app", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE ENUM app::Object { Circle { radius: Float64 }, Rectangle { width: Float64, height: Float64 } }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE app::drawings { id: Int32, shape: app::Object }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"INSERT app::drawings [{ id: 1, shape: 'circle', shape_circle_radius: 5.0 }]",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 2), Value::Uint64(1));
}

#[test]
fn test_insert_with_unit_sumtype_name() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE app", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE ENUM app::Status { Active, Inactive, Pending }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE app::tasks { id: Int32, status: app::Status }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"INSERT app::tasks [{ id: 1, status: 'active' }]",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 2), Value::Uint64(1));
}

#[test]
fn test_filter_by_variant_name() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE app", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE ENUM app::Object { Circle { radius: Float64 }, Rectangle { width: Float64, height: Float64 } }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE app::drawings { id: Int32, shape: app::Object }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"INSERT app::drawings [{ id: 1, shape: 'circle', shape_circle_radius: 5.0 }]",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"INSERT app::drawings [{ id: 2, shape: 'rectangle', shape_rectangle_width: 3.0, shape_rectangle_height: 4.0 }]",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"INSERT app::drawings [{ id: 3, shape: 'circle', shape_circle_radius: 10.0 }]",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"FROM app::drawings | FILTER shape == 'circle'",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	assert!(!r.is_empty());
	let result_set = &r[0];
	let id_col = row_values(&result_set.layout, &result_set.rows, "id");
	assert_eq!(id_col.len(), 2);
	let mut ids: Vec<Value> = (0..2).map(|i| id_col[i].clone()).collect();
	ids.sort_by_key(|v| match v {
		Value::Int32(n) => *n,
		_ => panic!("expected Int32"),
	});
	assert_eq!(ids, vec![Value::Int32(1), Value::Int32(3)]);
}

fn value_at(result_set: &ResultSet, column: usize) -> Value {
	row_values(&result_set.layout, &result_set.rows, &result_set.layout.columns()[column].name)[0].clone()
}
