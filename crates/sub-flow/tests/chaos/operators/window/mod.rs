// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod grid;
pub mod rolling;
pub mod session;
pub mod sliding;
pub mod tumbling;

use std::sync::Arc;

use reifydb_flow::context::FlowContext;
use reifydb_flow_async::operator::window::operator::{WindowConfig, WindowOperator};
use reifydb_model::{common::WindowKind, interface::catalog::flow::OperatorId};
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_runtime::context::RuntimeContext;
use reifydb_testing::sdk::builders::row_layout;
use reifydb_value::value::duration::Duration;

pub struct WindowSpec {
	pub kind: WindowKind,
	pub group_by: &'static str,
	pub aggregations: &'static str,
	pub drop: Option<Duration>,
}

use crate::{framework::generator, operators::routines};

pub fn build(spec: &WindowSpec, runtime: RuntimeContext) -> WindowOperator {
	build_immutable(spec, None, runtime)
}

pub fn build_immutable(spec: &WindowSpec, immutable: Option<Duration>, runtime: RuntimeContext) -> WindowOperator {
	let operator = OperatorId(1);

	WindowOperator::new(WindowConfig {
		parent_layout: Some(row_layout(&generator::shape()).unwrap()),
		operator,
		kind: spec.kind.clone(),
		group_by: parse_expression(spec.group_by).expect("group_by parses"),
		aggregations: parse_expression(spec.aggregations).expect("aggregations parse"),
		runtime_context: runtime,
		routines: routines(),
		drop: spec.drop,
		immutable,
		ctx: Arc::new(FlowContext::default()),
	})
	.expect("the window operator must build")
}
