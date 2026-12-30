// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::result_set::ResultSet;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_testing::{engine::create_test_admin_transaction, flow::rows::row_values};
use reifydb_transaction_api::transaction::{Transaction, query::QueryTransaction};
use reifydb_value::{
	params::Params,
	value::{Value, identity::IdentityId},
};

use crate::vm::executor::Executor;

#[test]
fn test_create_remote_namespace() {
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
	let result_set = &r[0];

	assert_eq!(value_at(result_set, 0), Value::Utf8("remote_ns".to_string()));
	assert_eq!(value_at(result_set, 1), Value::Bool(true));
}

#[test]
fn test_create_remote_namespace_if_not_exists() {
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
		"CREATE REMOTE NAMESPACE IF NOT EXISTS remote_ns WITH { grpc: 'localhost:50051' }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];
	assert_eq!(value_at(result_set, 0), Value::Utf8("remote_ns".to_string()));
	assert_eq!(value_at(result_set, 1), Value::Bool(false));
}

#[test]
fn test_query_remote_namespace_without_registry_returns_empty() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();
	let identity = IdentityId::root();

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE REMOTE NAMESPACE remote_ns WITH { grpc: 'http://localhost:50051' }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	txn.commit().unwrap();

	let mut qt = QueryTransaction::new(
		txn.multi.begin_query(txn.multi.generate_transaction_id()).unwrap(),
		txn.single.clone(),
		Arc::new(TransactionContext::new(identity, txn.context().runtime.clone())),
	);
	let r = instance.rql(&mut Transaction::Query(&mut qt), "FROM remote_ns::some_table", Params::default());
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	assert!(r.is_empty() || r.iter().all(|f| f.layout.user_columns().next().is_none()));
}

#[test]
fn test_create_remote_namespace_nested() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.rql(
		&mut Transaction::Admin(&mut txn),
		"CREATE REMOTE NAMESPACE blockchain::protocol WITH { grpc: '10.0.0.5:50051' }",
		Params::default(),
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let result_set = &r[0];

	assert_eq!(value_at(result_set, 0), Value::Utf8("blockchain::protocol".to_string()));
	assert_eq!(value_at(result_set, 1), Value::Bool(true));
}

fn value_at(result_set: &ResultSet, column: usize) -> Value {
	row_values(&result_set.layout, &result_set.rows, &result_set.layout.columns()[column].name)[0].clone()
}
