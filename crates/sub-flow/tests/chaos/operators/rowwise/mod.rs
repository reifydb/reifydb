// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod oracle;
pub mod workload;

use std::sync::Arc;

use rand::RngExt;
use reifydb_codec::row::layout::RowLayout;
use reifydb_core::interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability};
use reifydb_flow::{
	context::FlowContext,
	operator::{extend::ExtendOperator, filter::FilterOperator, map::MapOperator},
};
use reifydb_flow_async::operator::{HostOperator, OperatorOutput, host::HostContext};
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_runtime::context::RuntimeContext;
use reifydb_testing_chaos::{
	corpus::Corpus,
	fuzz::{run_reported, split},
	operator::{
		drive as driver,
		scenario::{BatchSize, Scenario},
	},
};
use reifydb_testing_sdk::builders::row_layout;
use reifydb_value::{error::ValueError, value::Value};

use crate::{
	framework::{generator, harness::Harness},
	operators::{
		routines,
		rowwise::{
			oracle::RowwiseOracle,
			workload::{IDENTITY_COLUMN, PAYLOAD_COLUMN, ROWWISE_OPERATOR, RowwiseRow, RowwiseWorkload},
		},
	},
};

/// The name the derived column is published under by map and extend.
pub const DERIVED_COLUMN: &str = "doubled";

/// The multiplier the derived column applies. Named so the RQL the operator is built from and the
/// arithmetic the oracle answers with cannot drift apart by a typo in one of them.
const FACTOR: i64 = 2;

/// One row-wise operator, as the pair of things that must agree: the RQL it is built from, and the
/// answer stated independently in Rust.

pub const MATRIX: [Shape; 3] = [
	Shape::Filter {
		threshold: 50,
	},
	Shape::Map,
	Shape::Extend,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Shape {
	/// Membership changes with the value, so an update can become an insert or a remove.
	Filter {
		threshold: i64,
	},

	/// Replaces the row with a projection, dropping the payload column.
	Map,

	/// Keeps every source column and appends a derived one.
	Extend,
}

impl Shape {
	pub fn label(self) -> &'static str {
		match self {
			Shape::Filter {
				..
			} => "filter",
			Shape::Map => "map",
			Shape::Extend => "extend",
		}
	}

	/// The expressions the operator is built from. A list rather than one string because
	/// `parse_expression` parses a single expression: a comma-separated projection is two parses
	/// concatenated, not one parse of a longer string.
	fn rql(self) -> Vec<String> {
		match self {
			Shape::Filter {
				threshold,
			} => vec![format!("{PAYLOAD_COLUMN} > {threshold}")],
			Shape::Map => vec![
				IDENTITY_COLUMN.to_string(),
				format!("{DERIVED_COLUMN}: {PAYLOAD_COLUMN} * {FACTOR}"),
			],
			Shape::Extend => vec![format!("{DERIVED_COLUMN}: {PAYLOAD_COLUMN} * {FACTOR}")],
		}
	}

	/// The output column indexes the driver compares. Extend appends a column, so it has one more
	/// than the other two; a projection that named only the first two would compare extend's output
	/// without ever looking at the column extend exists to add.
	pub fn projection(self) -> &'static [usize] {
		match self {
			Shape::Filter {
				..
			}
			| Shape::Map => &[0, 1],
			Shape::Extend => &[0, 1, 2],
		}
	}

	/// Whether a live row reaches the output at all. Only filter ever says no.
	pub fn admits(self, row: &RowwiseRow) -> bool {
		match self {
			Shape::Filter {
				threshold,
			} => row.value > threshold,
			Shape::Map | Shape::Extend => true,
		}
	}

	/// The output row, column for column, in the order the operator publishes them.
	///
	/// The widths are measured from the operator rather than assumed, and the derived column is where
	/// that matters: arithmetic promotes, so an int64 payload times a literal comes out int128 - the same
	/// promotion `math::sum` applies. A column that merely passes through keeps its width.
	/// `the_rowwise_operators_emit_what_their_oracles_render` is what pins this.
	pub fn render(self, row: &RowwiseRow) -> Vec<Value> {
		let derived = Value::Int128((row.value * FACTOR) as i128);
		match self {
			Shape::Filter {
				..
			} => vec![Value::Int32(row.identity()), Value::Int64(row.value)],
			Shape::Map => vec![Value::Int32(row.identity()), derived],
			Shape::Extend => vec![Value::Int32(row.identity()), Value::Int64(row.value), derived],
		}
	}
}

/// One of the three, as a concrete type. The harness needs a sized subject; an enum that delegates is the
/// smallest thing that gives all three shapes one driver.
pub enum Rowwise {
	Filter(FilterOperator),
	Map(MapOperator),
	Extend(ExtendOperator),
}

impl HostOperator for Rowwise {
	fn id(&self) -> OperatorId {
		match self {
			Rowwise::Filter(op) => HostOperator::id(op),
			Rowwise::Map(op) => HostOperator::id(op),
			Rowwise::Extend(op) => HostOperator::id(op),
		}
	}

	fn capabilities(&self) -> &[OperatorCapability] {
		match self {
			Rowwise::Filter(op) => HostOperator::capabilities(op),
			Rowwise::Map(op) => HostOperator::capabilities(op),
			Rowwise::Extend(op) => HostOperator::capabilities(op),
		}
	}

	fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
		match self {
			Rowwise::Filter(op) => HostOperator::apply(op, host, change),
			Rowwise::Map(op) => HostOperator::apply(op, host, change),
			Rowwise::Extend(op) => HostOperator::apply(op, host, change),
		}
	}

	fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
		match self {
			Rowwise::Filter(op) => HostOperator::output_layout(op),
			Rowwise::Map(op) => HostOperator::output_layout(op),
			Rowwise::Extend(op) => HostOperator::output_layout(op),
		}
	}
}

pub fn build(shape: Shape, runtime: RuntimeContext) -> Rowwise {
	let parent = row_layout(&generator::shape()).unwrap();
	let input_system = parent.system_columns();
	let parent_schema = Some(parent.user_layout().unwrap());
	let expressions: Vec<_> = shape
		.rql()
		.iter()
		.flat_map(|text| parse_expression(text).expect("the shape's expression parses"))
		.collect();
	let ctx = Arc::new(FlowContext::default());
	match shape {
		Shape::Filter {
			..
		} => Rowwise::Filter(
			FilterOperator::new(
				Some(row_layout(&generator::shape()).unwrap()),
				ROWWISE_OPERATOR,
				expressions,
				routines(),
				runtime,
				ctx,
			)
			.expect("the filter operator must build"),
		),
		Shape::Map => Rowwise::Map(
			MapOperator::new(parent_schema, ROWWISE_OPERATOR, expressions, routines(), runtime, ctx)
				.expect("the map operator must build")
				.with_input_system(input_system)
				.with_input_layout(Some(parent)),
		),
		Shape::Extend => Rowwise::Extend(
			ExtendOperator::new(parent_schema, ROWWISE_OPERATOR, expressions, routines(), runtime, ctx)
				.expect("the extend operator must build")
				.with_input_system(input_system)
				.with_input_layout(Some(parent)),
		),
	}
}

#[derive(Debug, Clone)]
pub struct Params {
	pub shape: Shape,
	pub value_ceiling: i64,
	pub steps: u32,
	pub batch_max: u32,
	pub live_max: usize,
	pub remove_pct: u32,
	pub update_pct: u32,
}

pub fn drive(seed: u64, params: Params) -> Corpus {
	let mut harness = Harness::new(|runtime| build(params.shape, runtime));
	let workload = RowwiseWorkload {
		value_ceiling: params.value_ceiling,
		shape: params.shape,
	};
	let mut model = RowwiseOracle::new(params.shape);

	driver::drive(
		seed,
		Scenario::mixed(params.steps)
			.with_batch(BatchSize::Geometric {
				p: 0.45,
				max: params.batch_max,
			})
			.with_mix(params.remove_pct, params.update_pct, 0)
			.with_live_max(params.live_max),
		&mut harness,
		&workload,
		&mut model,
	)
	.assert_clean()
	.corpus
}

pub fn random_params(seed: u64) -> (u64, Params) {
	let (mut rng, sequence_seed) = split(seed);
	let batch_max = rng.random_range(1..=8u32);
	let value_ceiling = rng.random_range(4..=100i64);
	let shape = match rng.random_range(0..3u32) {
		0 => Shape::Filter {
			// Spans the range so the sweep reaches both the almost-everything-passes and the
			// almost-nothing-passes ends, where an update crossing the predicate is common or rare.
			threshold: rng.random_range(0..=value_ceiling),
		},
		1 => Shape::Map,
		_ => Shape::Extend,
	};
	let params = Params {
		shape,
		value_ceiling,
		batch_max,
		steps: rng.random_range(30..=90u32).min((320 / batch_max).max(30)),
		live_max: rng.random_range(8..=60usize),
		remove_pct: rng.random_range(5..=35u32),
		update_pct: rng.random_range(20..=50u32),
	};
	(sequence_seed, params)
}

pub fn drive_random(seed: u64) {
	let (sequence_seed, params) = random_params(seed);
	let run = params.clone();
	run_reported("rowwise_random_chaos", sequence_seed, &params, || {
		drive(sequence_seed, run);
	});
}
