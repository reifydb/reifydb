// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	common::{WindowKind, WindowSize},
	interface::catalog::flow::OperatorId,
	value::rows::typed_column,
};
use reifydb_flow::context::FlowContext;
use reifydb_flow_async::operator::{
	HostOperator,
	aggregation::operator::AggregateOperator,
	window::operator::{WindowConfig, WindowOperator},
};
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_rql_expression::Expression;
use reifydb_test_harness::engine::TestEngine;
use reifydb_testing_flow::rows::typed_columns;
use reifydb_value::{
	fragment::Fragment,
	value::{
		duration::Duration,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

const OUTPUTS: [&str; 3] = [
	"n: math::count(latency)",
	"p: stats::approx_percentile(latency, 0.5, 0.01)",
	"sum99: stats::approx_percentile(latency, 0.99, 0.01) + stats::approx_percentile(latency, 0.5, 0.01)",
];

fn parent() -> RowLayout {
	RowLayout::overlay([("a", ValueType::Int32), ("b", ValueType::Int32), ("latency", ValueType::Float64)].map(
		|(name, value_type)| {
			let (field_type, _) = typed_column(
				Some(TypeSpec::bare(value_type)),
				Vec::new(),
				&|| Fragment::internal("none"),
				|row, expected, found| {
					panic!("{name} row {row} holds a {found} value, the column is {expected}")
				},
			)
			.unwrap();
			(name.to_string(), field_type)
		},
	))
	.unwrap()
}

fn expressions(sources: &[&str]) -> Vec<Expression> {
	sources.iter().flat_map(|source| parse_expression(source).expect("expression parses")).collect()
}

fn described(layout: Option<RowLayout>) -> Vec<(String, TypeSpec)> {
	typed_columns(&layout.expect("the operator must report its output schema"), &[])
		.into_iter()
		.map(|(name, field_type, _)| {
			(
				name,
				TypeSpec {
					value_type: field_type.value_type,
					optional: field_type.optional,
				},
			)
		})
		.collect()
}

#[test]
fn a_flow_aggregate_output_schema_is_its_group_keys_then_its_outputs_never_its_input_or_slot_columns() {
	// A downstream natural join keys on these names, so an input column or an __aggregate slot here breaks it.
	let engine = TestEngine::new();
	let operator = AggregateOperator::new(
		Some(parent()),
		OperatorId(71),
		expressions(&["a"]),
		expressions(&OUTPUTS),
		engine.executor().routines.clone(),
		engine.executor().runtime_context.clone(),
	)
	.expect("the aggregate operator must build");

	assert_eq!(
		described(HostOperator::output_layout(&operator).unwrap().map(|layout| layout.user_layout().unwrap())),
		vec![
			("a".to_string(), TypeSpec::bare(ValueType::Int32)),
			("n".to_string(), TypeSpec::optional(ValueType::Int64)),
			("p".to_string(), TypeSpec::optional(ValueType::Float64)),
			("sum99".to_string(), TypeSpec::optional(ValueType::Float64)),
		]
	);
}

#[test]
fn a_flow_window_output_schema_is_its_group_keys_then_its_outputs_including_the_window_bounds() {
	// window::start is an output like any aggregate, so leaving it out would hide a column a join can share.
	let engine = TestEngine::new();
	let operator = WindowOperator::new(WindowConfig {
		parent_layout: Some(parent()),
		operator: OperatorId(72),
		kind: WindowKind::Tumbling {
			size: WindowSize::Duration(Duration::from_seconds(60).expect("60 seconds is a duration")),
		},
		group_by: expressions(&["a"]),
		aggregations: expressions(&[
			OUTPUTS[0],
			OUTPUTS[1],
			OUTPUTS[2],
			"opened: window::start()",
			"closed: window::end()",
		]),
		runtime_context: engine.executor().runtime_context.clone(),
		routines: engine.executor().routines.clone(),
		drop: None,
		immutable: None,
		ctx: Arc::new(FlowContext::default()),
	})
	.expect("the window operator must build");

	assert_eq!(
		described(HostOperator::output_layout(&operator).unwrap().map(|layout| layout.user_layout().unwrap())),
		vec![
			("a".to_string(), TypeSpec::bare(ValueType::Int32)),
			("n".to_string(), TypeSpec::optional(ValueType::Int64)),
			("p".to_string(), TypeSpec::optional(ValueType::Float64)),
			("sum99".to_string(), TypeSpec::optional(ValueType::Float64)),
			("opened".to_string(), TypeSpec::optional(ValueType::DateTime)),
			("closed".to_string(), TypeSpec::optional(ValueType::DateTime)),
		]
	);
}
