// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, ChangeOrigin, Diff},
	},
};
use reifydb_flow_async::operator::{HostOperator, aggregation::operator::AggregateOperator, host::TxnHostContext};
use reifydb_rql::expression::parse_expression;
use reifydb_test_harness::{engine::TestEngine, operator::transaction::FlowTxn};
use reifydb_testing_flow::rows::{layout_of, rows_of};
use reifydb_value::value::{
	Value,
	datetime::DateTime,
	digest::Digest,
	system_columns::SystemColumn,
	value_type::{ValueType, type_spec::TypeSpec},
};

const SOURCE_OPERATOR: OperatorId = OperatorId(41);
const AGGREGATE_OPERATOR: OperatorId = OperatorId(42);

fn digest(values: &[f64]) -> Value {
	let mut digest = Digest::new(ValueType::Float64, 10_000).unwrap();
	for value in values {
		digest.add_value(&Value::float64(*value)).unwrap();
	}
	Value::Digest(Box::new(digest))
}

#[test]
fn flow_aggregate_by_a_digest_column_is_an_error_like_the_batch_group_by() {
	// Batch refuses a digest group key with AGGREGATE_008, so a view grouping by one must not build groups from it.
	let engine = TestEngine::new();
	let mut operator = AggregateOperator::new(
		None,
		AGGREGATE_OPERATOR,
		parse_expression("d").expect("group key parses"),
		parse_expression("n: math::count(k)").expect("aggregation parses"),
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
	)
	.expect("the aggregate operator must build");
	let ty = ValueType::Digest {
		inner: Box::new(ValueType::Float64),
		accuracy: 10_000,
	};
	let at = DateTime::from_millis(1_000_000);
	let layout = layout_of(&[
		("k", TypeSpec::bare(ValueType::Int32)),
		("d", TypeSpec::bare(ty)),
		(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
		(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
		(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
	]);
	let rows = rows_of(
		&layout,
		[(1, 1u64, digest(&[1.0, 2.0])), (2, 2u64, digest(&[3.0, 4.0]))]
			.into_iter()
			.map(|(k, number, d)| {
				vec![
					("k", Value::Int32(k)),
					("d", d),
					(SystemColumn::RowNumbers.name(), Value::Uint64(number)),
					(SystemColumn::CreatedAt.name(), Value::DateTime(at)),
					(SystemColumn::UpdatedAt.name(), Value::DateTime(at)),
					(SystemColumn::Time.name(), Value::DateTime(at)),
				]
			})
			.collect(),
	);
	operator = operator.with_input_layout(Some(layout.clone()));
	let mut diff = Diff::insert(rows);
	diff.set_origin(Some(ChangeOrigin::Flow(SOURCE_OPERATOR)));
	let change = Change::from_flow(SOURCE_OPERATOR, ChangeVersion::from(CommitVersion(1)), vec![diff], at);
	let mut txn = engine.flow_txn().deferred();

	let result = operator.apply(&mut TxnHostContext::new(&mut txn, AGGREGATE_OPERATOR), change);

	match result {
		Ok(output) => panic!("a digest group key must be an error, got {:?}", output.diffs),
		Err(err) => assert_eq!(err.diagnostic().code, "AGGREGATE_008"),
	}
}
