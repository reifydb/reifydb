// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_routine_abi::value_call::collect_batch;
use arrow_array::RecordBatch;
use std::sync::Arc;

use reifydb_codec::frame::Frame;
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_transaction::transaction::query::QueryTransaction;
use reifydb_value::{
	params::Params,
	value::{
		Value, column_view::ColumnView, identity::IdentityId, system_columns::user_columns,
	},
};

use crate::vm::{Admin, Query, executor::Executor};

#[test]
fn test_create_remote_namespace() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE REMOTE NAMESPACE remote_ns WITH { grpc: 'localhost:50051' }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];

	assert_eq!(value_at(frame, 0), Value::Utf8("remote_ns".to_string()));
	assert_eq!(value_at(frame, 1), Value::Bool(true));
}

#[test]
fn test_create_remote_namespace_if_not_exists() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE REMOTE NAMESPACE remote_ns WITH { grpc: 'localhost:50051' }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE REMOTE NAMESPACE IF NOT EXISTS remote_ns WITH { grpc: 'localhost:50051' }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];
	assert_eq!(value_at(frame, 0), Value::Utf8("remote_ns".to_string()));
	assert_eq!(value_at(frame, 1), Value::Bool(false));
}

#[test]
fn test_query_remote_namespace_without_registry_returns_empty() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();
	let identity = IdentityId::root();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE REMOTE NAMESPACE remote_ns WITH { grpc: 'http://localhost:50051' }",
			params: Params::default(),
		},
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
	let r = instance.query(
		&mut qt,
		Query {
			rql: "FROM remote_ns::some_table",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}

	assert!(r.is_empty() || r.iter().all(|f| user_columns(&*Box::leak(Box::new(batch_from_frame(&f)))).next().is_none()));
}

#[test]
fn test_create_remote_namespace_nested() {
	let instance = Executor::testing();
	let mut txn = create_test_admin_transaction();

	let r = instance.admin(
		&mut txn,
		Admin {
			rql: "CREATE REMOTE NAMESPACE blockchain::protocol WITH { grpc: '10.0.0.5:50051' }",
			params: Params::default(),
		},
	);
	if let Some(e) = r.error {
		panic!("{e:?}");
	}
	let frame = &r[0];

	assert_eq!(value_at(frame, 0), Value::Utf8("blockchain::protocol".to_string()));
	assert_eq!(value_at(frame, 1), Value::Bool(true));
}

fn value_at(frame: &Frame, column: usize) -> Value {
	ColumnView::try_from((Box::leak(Box::new(batch_from_frame(&frame))).column(column), Box::leak(Box::new(batch_from_frame(&frame))).schema_ref().field(column))).unwrap().get_value(0)
}

fn batch_from_frame(frame: &Frame) -> RecordBatch {
	collect_batch(&frame.layout, &frame.rows).unwrap()
}
