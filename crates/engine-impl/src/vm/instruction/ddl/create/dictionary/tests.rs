// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::create_test_admin_transaction, flow::rows::row_values};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{params::Params, value::Value};

use crate::vm::executor::Executor;

#[test]
fn test_create_dictionary() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE test_namespace", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE DICTIONARY test_namespace::test_dictionary FOR Utf8 AS Uint32",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Uint64(16385));
	assert_eq!(value_at(result_set, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("test_dictionary".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Bool(true));

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE DICTIONARY IF NOT EXISTS test_namespace::test_dictionary FOR Utf8 AS Uint32",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Uint64(16385));
	assert_eq!(value_at(result_set, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("test_dictionary".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Bool(false));

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE DICTIONARY test_namespace::test_dictionary FOR Utf8 AS Uint32",
		Params::default(),
	);
	assert!(r.is_err());
	assert_eq!(r.error.unwrap().diagnostic().code, "CA_108");
}

#[test]
fn test_create_same_dictionary_in_different_shape() {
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
		"CREATE DICTIONARY test_namespace::test_dictionary FOR Utf8 AS Uint32",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Uint64(16385));
	assert_eq!(value_at(result_set, 1), Value::Utf8("test_namespace".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("test_dictionary".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Bool(true));

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE DICTIONARY another_shape::test_dictionary FOR Utf8 AS Uint32",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Uint64(16386));
	assert_eq!(value_at(result_set, 1), Value::Utf8("another_shape".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("test_dictionary".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Bool(true));
}

fn value_at(result_set: &ResultSet, column: usize) -> Value {
	row_values(&result_set.layout, &result_set.rows, &result_set.layout.columns()[column].name)[0].clone()
}
