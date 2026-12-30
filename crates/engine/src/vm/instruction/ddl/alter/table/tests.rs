// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{
	engine::{TestAdminTransaction, create_test_admin_transaction},
	flow::rows::row_values,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{params::Params, value::Value};

use crate::vm::executor::Executor;

fn setup() -> (Executor, TestAdminTransaction) {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE app", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE TABLE app::users { id: Int32, name: Utf8 }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	(instance, txn)
}

#[test]
fn test_alter_table_add_column() {
	let (instance, mut txn) = setup();

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"ALTER TABLE app::users ADD COLUMN email: Utf8",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Utf8("ADD COLUMN".to_string()));
	assert_eq!(value_at(result_set, 1), Value::Utf8("app".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("users".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Utf8("email".to_string()));
}

#[test]
fn test_alter_table_drop_column() {
	let (instance, mut txn) = setup();

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"ALTER TABLE app::users DROP COLUMN name",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Utf8("DROP COLUMN".to_string()));
	assert_eq!(value_at(result_set, 1), Value::Utf8("app".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("users".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Utf8("name".to_string()));
}

#[test]
fn test_alter_table_rename_column() {
	let (instance, mut txn) = setup();

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"ALTER TABLE app::users RENAME COLUMN name TO full_name",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Utf8("RENAME COLUMN".to_string()));
	assert_eq!(value_at(result_set, 1), Value::Utf8("app".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Utf8("users".to_string()));
	assert_eq!(value_at(result_set, 3), Value::Utf8("name -> full_name".to_string()));
}

#[test]
fn test_alter_table_drop_nonexistent_column() {
	let (instance, mut txn) = setup();

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"ALTER TABLE app::users DROP COLUMN nonexistent",
		Params::default(),
	);
	assert!(r.is_err());
	assert_eq!(r.error.unwrap().diagnostic().code, "CA_039");
}

#[test]
fn test_alter_table_rename_nonexistent_column() {
	let (instance, mut txn) = setup();

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"ALTER TABLE app::users RENAME COLUMN nonexistent TO new_name",
		Params::default(),
	);
	assert!(r.is_err());
	assert_eq!(r.error.unwrap().diagnostic().code, "CA_039");
}

fn value_at(result_set: &ResultSet, column: usize) -> Value {
	row_values(&result_set.layout, &result_set.rows, &result_set.layout.columns()[column].name)[0].clone()
}
