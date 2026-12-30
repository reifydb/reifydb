// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::create_test_admin_transaction, flow::rows::row_values};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{params::Params, value::Value};

use crate::vm::executor::Executor;

#[test]
fn test_alter_remote_namespace() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE REMOTE NAMESPACE remote_ns WITH { grpc: 'localhost:50051' }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"ALTER REMOTE NAMESPACE remote_ns WITH { grpc: 'newhost:50051' }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];

	assert_eq!(value_at(result_set, 0), Value::Utf8("remote_ns".to_string()));
	assert_eq!(value_at(result_set, 1), Value::Bool(true));
}

fn value_at(result_set: &ResultSet, column: usize) -> Value {
	row_values(&result_set.layout, &result_set.rows, &result_set.layout.columns()[column].name)[0].clone()
}
