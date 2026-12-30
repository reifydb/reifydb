// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::layout::RowLayout;
use reifydb_flow_window::{coord::ByDateTime, settings::WindowSettings, span::WindowSpan, state::seal::coord::Coord};
use reifydb_model::{
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	metrics::heap::HeapSize,
	operator_with::ApplyWith,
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
			operator::{CarryEmit, WindowedOperator},
			row::{Carry, RowDriver},
		},
	},
	row,
};
use reifydb_testing::sdk::{builders::TestChangeBuilder, in_process::harness::InProcessOperatorHarness};
use reifydb_value::{
	config::ExtensionParams,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::sdk_suite::sdk::{
	members::{
		STATES, VolumeAccumulator, group_with, input_fields, input_row, mounted, row_times, state_keys_of,
		window_order,
	},
	output_layout, read,
};

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub struct CarryOut {
	group: String,
	window_start: u64,
	volume: f64,
	carry_in: f64,
	has_carry: bool,
}

row!(CarryOut {
	group: String,
	window_start: u64,
	volume: f64,
	carry_in: f64,
	has_carry: bool
});

pub struct CarryProbe;

impl OperatorMetadata for CarryProbe {
	const NAME: &'static str = "member_carry_probe";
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
			name: "window_start",
			type_constraint: TypeConstraint::of(ValueType::Uint64),
			description: "window_start",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "volume",
			type_constraint: TypeConstraint::of(ValueType::Float64),
			description: "volume",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "carry_in",
			type_constraint: TypeConstraint::of(ValueType::Float64),
			description: "carry_in",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "has_carry",
			type_constraint: TypeConstraint::of(ValueType::Bool),
			description: "has_carry",
			dictionary_of: None,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for CarryProbe {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = VolumeAccumulator;
	type Output = CarryOut;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn coord(&self, cols: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByDateTime>>, SdkError> {
		Ok(row_times(cols, rows))
	}

	fn extract(
		&self,
		_ctx: &mut impl GuestContext<Windowed>,
		cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(String, f64)>>, SdkError> {
		rows.iter()
			.map(|&i| {
				let Some(row) = cols.row(i) else {
					return Ok(None);
				};
				let (Some(group), Some(size)) = (row.utf8("group")?, row.f64("size")?) else {
					return Ok(None);
				};
				Ok(Some((group.to_string(), size)))
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> VolumeAccumulator {
		VolumeAccumulator::default()
	}
}

impl CarryEmit for CarryProbe {
	type Carry = f64;

	fn build_output(
		&self,
		group: &String,
		span: WindowSpan<ByDateTime>,
		value: &f64,
		prev: Option<&f64>,
	) -> Option<CarryOut> {
		Some(CarryOut {
			group: group.clone(),
			window_start: span.start.to_order(),
			volume: *value,
			carry_in: prev.copied().unwrap_or(0.0),
			has_carry: prev.is_some(),
		})
	}

	fn carry_forward(&self, value: &f64, _prev: Option<&f64>) -> Option<f64> {
		Some(*value)
	}
}

pub fn carry_probe(node: u64, with: ApplyWith) -> InProcessOperatorHarness<RowDriver<CarryProbe, Carry>> {
	mounted(node, with, input_fields()).expect("the carry probe driver mounts")
}

pub fn carried(layout: &RowLayout, change: &Change) -> Vec<(u64, f64, Option<f64>)> {
	change.diffs
		.iter()
		.flat_map(|diff| {
			let rows = diff.post().expect("this test only opens and grows windows");
			(0..diff.row_count()).map(move |row| {
				let carry = read::<bool>((layout, rows, row), "has_carry")
					.expect("has_carry")
					.then(|| read::<f64>((layout, rows, row), "carry_in").expect("carry_in"));
				(
					read::<u64>((layout, rows, row), "window_start").expect("window_start"),
					read::<f64>((layout, rows, row), "volume").expect("volume"),
					carry,
				)
			})
		})
		.collect()
}

#[test]
fn a_carry_group_carries_each_member_value_across_its_own_windows() {
	// Fails when carry engines share one state id: a member reads the value another member closed on.
	let mut group = carry_probe(1, group_with(86_400_000));
	let layout = output_layout(&group);
	let mut apply = |rn: u64, at_ms: u64, size: f64| {
		let change = TestChangeBuilder::new().insert(input_row(rn, "BTC", at_ms, size)).build();
		let out = group.apply_members(change).expect("a member node emits per member");
		out.iter().map(|member| carried(&layout, member)).collect::<Vec<_>>()
	};

	let first = apply(1, 0, 10.0);
	let second = apply(2, 1_500, 5.0);
	let third = apply(3, 61_000, 2.0);

	assert_eq!(first, vec![vec![(window_order(0), 10.0, None)]; 3]);
	assert_eq!(second[0], [(window_order(1_000), 5.0, Some(10.0))], "the second carries its own first window");
	assert_eq!(second[1], [(window_order(0), 15.0, None)]);
	assert_eq!(second[2], [(window_order(0), 15.0, None)]);
	assert_eq!(third[0], [(window_order(61_000), 2.0, Some(5.0))], "the second carries its own last window");
	assert_eq!(third[1], [(window_order(60_000), 2.0, Some(15.0))], "the minute carries its own first window");
	assert_eq!(third[2], [(window_order(0), 17.0, None)], "the hour has no closed window to carry");
	for state in STATES {
		assert!(state_keys_of(&group, state) > 0, "member state id {} must hold its own rows", state.0);
	}
}
