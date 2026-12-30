// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{env, process::Command};

use reifydb_codec::row::shape::RowShapeField;
use reifydb_flow_window::{
	accumulator::{
		TailShare, WindowAccumulator,
		invertible::{moments::Moments, ordf64::OrdF64},
	},
	coord::ByDateTime,
	settings::WindowSettings,
	span::WindowSpan,
};
use reifydb_model::{
	common::{WindowKind, WindowSize},
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	metrics::heap::HeapSize,
	operator_with::{ApplyWith, Windows, WithSpan},
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		OperatorMetadata,
		column::operator::OperatorColumn,
		context::{GuestContext, Windowed},
		parameter::OperatorParameter,
		view::{ColumnsView, RowView},
		windowed::{
			operator::{Emit, NoRolling, WindowedOperator},
			row::RowDriver,
		},
	},
	row,
};
use reifydb_testing::{
	chaos::operator::event::Row as CoreRow,
	crash,
	sdk::{
		builders::{TestChangeBuilder, TestOperatorRowBuilder, operator_layout},
		in_process::harness::builder::InProcessOperatorHarnessBuilder,
	},
};
use reifydb_value::{
	config::ExtensionParams,
	factory::time::millis,
	value::{Value, constraint::TypeConstraint, datetime::DateTime, value_type::ValueType},
};

const CHILD_ENV: &str = "REIFYDB_WINDOWED_READ_ERROR_CHILD";
const CHILD_TEST: &str =
	"sdk_suite::sdk::windowed_read_error::a_read_error_in_extract_aborts_the_apply_instead_of_skipping_the_row";

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, Default, HeapSize)]
struct SumAccumulator {
	moments: Moments,
}

impl WindowAccumulator for SumAccumulator {
	type Contributions = Vec<f64>;
	type Output = OrdF64;

	fn add(&mut self, contributions: &[f64]) {
		for contribution in contributions {
			self.moments.add(*contribution);
		}
	}

	fn remove(&mut self, contributions: &[f64]) {
		for contribution in contributions {
			self.moments.remove(*contribution);
		}
	}

	fn finalize(&self) -> Option<OrdF64> {
		(!self.moments.is_empty()).then(|| OrdF64::new(self.moments.sum()).expect("finite"))
	}
}

impl TailShare<ByDateTime> for SumAccumulator {}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
struct SumOut {
	group: String,
	total: f64,
}

row!(SumOut {
	group: String,
	total: f64
});

struct ReadsSizeAsInt;

impl OperatorMetadata for ReadsSizeAsInt {
	const NAME: &'static str = "reads_size_as_int";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test fixture";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "group",
			type_constraint: TypeConstraint::of(ValueType::Utf8),
			description: "group",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "total",
			type_constraint: TypeConstraint::of(ValueType::Float64),
			description: "total",
			dictionary_of: None,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for ReadsSizeAsInt {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = SumAccumulator;
	type Output = SumOut;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn coord(&self, cols: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByDateTime>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<ByDateTime>, SdkError> {
						Ok(row.row_time().map(ByDateTime))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn extract(
		&self,
		_ctx: &mut impl GuestContext<Windowed>,
		cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(String, f64)>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<(String, f64)>, SdkError> {
						let (Some(group), Some(size)) = (row.utf8("group")?, row.i32("size")?)
						else {
							return Ok(None);
						};
						Ok(Some((group.to_string(), size as f64)))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> SumAccumulator {
		SumAccumulator::default()
	}
}

impl Emit for ReadsSizeAsInt {
	type Kinds = NoRolling;

	fn build_output(&self, group: &String, _span: WindowSpan<ByDateTime>, value: &OrdF64) -> Option<SumOut> {
		Some(SumOut {
			group: group.clone(),
			total: value.get(),
		})
	}
}

fn input_fields() -> Vec<RowShapeField> {
	vec![RowShapeField::of("group", ValueType::Utf8), RowShapeField::of("size", ValueType::Float64)]
}

fn float_size_row() -> CoreRow {
	TestOperatorRowBuilder::new(1)
		.with_values(vec![Value::Utf8("BTC".into()), Value::float64(10.0)])
		.with_fields(input_fields())
		.with_time(DateTime::from_millis(0))
		.build()
}

#[test]
fn a_read_error_in_extract_aborts_the_apply_instead_of_skipping_the_row() {
	// Skipping would drop the row from every window and emit plausible totals built on missing data.
	if env::var(CHILD_ENV).is_ok() {
		let mut h = InProcessOperatorHarnessBuilder::<RowDriver<ReadsSizeAsInt>>::new()
			.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
			.with(ApplyWith {
				windows: Windows::Single(
					WindowKind::Tumbling {
						size: WindowSize::Duration(millis(60)),
					},
					None,
				),
				drop: Some(WithSpan::Duration(millis(3_600_000))),
				forget: None,
			})
			.build()
			.expect("harness");
		let _ = h.apply(TestChangeBuilder::new().insert(float_size_row()).build());
		eprintln!("a read error in extract returned instead of aborting");
		return;
	}

	let exe = env::current_exe().expect("current_exe");
	let output =
		crash::run_child(Command::new(&exe).args(["--exact", CHILD_TEST, "--nocapture"]).env(CHILD_ENV, "1"));

	let stderr = String::from_utf8_lossy(&output.stderr);
	assert!(!output.status.success(), "reading a float64 column as i32 must fail the apply; stderr={stderr:?}");
	let reason = stderr.lines().find(|line| line.starts_with("reason:")).unwrap_or_default();
	assert!(reason.contains("size"), "the error must name the column, got {reason:?}");
}
