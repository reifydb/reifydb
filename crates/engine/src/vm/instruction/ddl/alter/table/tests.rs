// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::{TestAdminTransaction, create_test_admin_transaction};
use reifydb_testing_flow::rows::row_values;
use reifydb_transaction::transaction::Transaction;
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
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Utf8("ADD COLUMN".to_string()));
	assert_eq!(value_at(frame, 1), Value::Utf8("app".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("users".to_string()));
	assert_eq!(value_at(frame, 3), Value::Utf8("email".to_string()));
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
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Utf8("DROP COLUMN".to_string()));
	assert_eq!(value_at(frame, 1), Value::Utf8("app".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("users".to_string()));
	assert_eq!(value_at(frame, 3), Value::Utf8("name".to_string()));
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
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Utf8("RENAME COLUMN".to_string()));
	assert_eq!(value_at(frame, 1), Value::Utf8("app".to_string()));
	assert_eq!(value_at(frame, 2), Value::Utf8("users".to_string()));
	assert_eq!(value_at(frame, 3), Value::Utf8("name -> full_name".to_string()));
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

fn value_at(frame: &Frame, column: usize) -> Value {
	row_values(&frame.layout, &frame.rows, &frame.layout.columns()[column].name)[0].clone()
}
