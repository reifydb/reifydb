// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::create_test_admin_transaction, flow::rows::row_values};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{params::Params, value::Value};

use crate::vm::executor::Executor;

#[test]
fn test_create_namespace() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE my_shape", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];

	assert_eq!(value_at(result_set, 0), Value::Uint64(16385));
	assert_eq!(value_at(result_set, 1), Value::Utf8("my_shape".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Bool(true));

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE NAMESPACE IF NOT EXISTS my_shape",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Uint64(16385));
	assert_eq!(value_at(result_set, 1), Value::Utf8("my_shape".to_string()));
	assert_eq!(value_at(result_set, 2), Value::Bool(false));

	let r = instance.rql(&mut Transaction::Admin(&mut txn), "CREATE NAMESPACE my_shape", Params::default());
	assert!(r.is_err());
	assert_eq!(r.error.unwrap().diagnostic().code, "CA_001");
}

fn value_at(result_set: &ResultSet, column: usize) -> Value {
	row_values(&result_set.layout, &result_set.rows, &result_set.layout.columns()[column].name)[0].clone()
}
