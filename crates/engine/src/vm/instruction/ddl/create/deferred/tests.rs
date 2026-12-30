// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::create_test_admin_transaction_with_internal_shape, flow::rows::row_values};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{params::Params, value::Value};

use crate::vm::executor::Executor;

#[test]
fn test_create_view() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction_with_internal_shape();

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE test_namespace", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE test_namespace::src { id: Int32 }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE DEFERRED VIEW test_namespace::test_view { id: Int32 } AS { FROM test_namespace::src }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];

	assert_eq!(value_at(result_set, 0), Value::Uint64(16387));
	assert_eq!(value_at(result_set, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("test_view".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Bool(true));

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE DEFERRED VIEW test_namespace::test_view { id: Int32 } AS { FROM test_namespace::src }",
		Params::default(),
	);
	assert!(r.is_err());
	assert_eq!(r.error.unwrap().diagnostic().code, "CA_003");
}

#[test]
fn test_create_same_view_in_different_shape() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction_with_internal_shape();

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
		"CREATE TABLE test_namespace::src { id: Int32 }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE another_shape::src { id: Int32 }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE DEFERRED VIEW test_namespace::test_view { id: Int32 } AS { FROM test_namespace::src }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];

	assert_eq!(value_at(result_set, 0), Value::Uint64(16388));
	assert_eq!(value_at(result_set, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("test_view".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Bool(true));

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE DEFERRED VIEW another_shape::test_view { id: Int32 } AS { FROM another_shape::src }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Uint64(16389));
	assert_eq!(value_at(result_set, 1), Value::Utf8("another_shape".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("test_view".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Bool(true));
}

fn value_at(result_set: &ResultSet, column: usize) -> Value {
	row_values(&result_set.layout, &result_set.rows, &result_set.layout.columns()[column].name)[0].clone()
}
