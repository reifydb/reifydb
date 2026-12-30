// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::BTreeMap,
	sync::{Mutex, PoisonError},
};

use reifydb_codec::row::{layout::RowLayout, shape::RowShapeField};
use reifydb_flow_window::{
	accumulator::{TailShare, WindowAccumulator, invertible::moments::Moments},
	coord::ByDateTime,
	settings::WindowSettings,
	span::WindowSpan,
	state::seal::coord::Coord,
};
use reifydb_model::{
	common::{WindowKind, WindowSize},
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	key::operator::state::OperatorStateKey,
	metrics::heap::HeapSize,
	operator_with::{ApplyWith, MemberWith, Windows, WithSpan},
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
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
	sdk::{
		builders::{TestOperatorRowBuilder, operator_layout},
		in_process::harness::{InProcessOperatorHarness, builder::InProcessOperatorHarnessBuilder},
	},
};
use reifydb_value::{
	config::ExtensionParams,
	factory::time::millis,
	value::{
		Value, constraint::TypeConstraint, datetime::DateTime, diff_type::DiffType, duration::Duration,
		value_type::ValueType,
	},
};

use crate::sdk_suite::sdk::read;

mod carry;
mod carry_row;
mod cell;
mod equal;
mod plain;
mod single;

pub const SIZES: [u64; 3] = [1_000, 60_000, 3_600_000];
pub const STATES: [OperatorId; 3] = [OperatorId(11), OperatorId(12), OperatorId(13)];
pub const REFUSED_SIZE: u64 = 7_000;
pub const VOLUME_COLUMNS: &[OperatorColumn] = &[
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
];

#[derive(Clone, Debug, Default, PartialEq)]
pub struct ProbeLog {
	pub extracted_rows: usize,
	pub checked_sizes: Vec<Duration>,
}

static PROBES: Mutex<BTreeMap<u64, ProbeLog>> = Mutex::new(BTreeMap::new());

pub fn probe_log(node: OperatorId) -> ProbeLog {
	PROBES.lock().unwrap_or_else(PoisonError::into_inner).get(&node.0).cloned().unwrap_or_default()
}

fn note(node: OperatorId, record: impl FnOnce(&mut ProbeLog)) {
	record(PROBES.lock().unwrap_or_else(PoisonError::into_inner).entry(node.0).or_default());
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, Default, HeapSize)]
pub struct VolumeAccumulator {
	moments: Moments,
}

impl WindowAccumulator for VolumeAccumulator {
	type Contributions = Vec<f64>;
	type Output = f64;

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

	fn finalize(&self) -> Option<f64> {
		(!self.moments.is_empty()).then(|| self.moments.sum())
	}
}

impl<C: Coord> TailShare<C> for VolumeAccumulator {}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub struct VolumeOut {
	group: String,
	window_start: u64,
	volume: f64,
}

row!(VolumeOut {
	group: String,
	window_start: u64,
	volume: f64
});

pub struct Probe {
	node: OperatorId,
}

impl OperatorMetadata for Probe {
	const NAME: &'static str = "member_probe";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test fixture";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = VOLUME_COLUMNS;
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

pub fn row_times(cols: &impl ColumnsView, rows: &[usize]) -> Vec<Option<ByDateTime>> {
	rows.iter().map(|&i| cols.row(i).and_then(|row| row.row_time().map(ByDateTime))).collect()
}

impl WindowedOperator for Probe {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = VolumeAccumulator;
	type Output = VolumeOut;

	fn create(operator_id: OperatorId, _params: &ExtensionParams) -> Result<Self, SdkError> {
		Ok(Self {
			node: operator_id,
		})
	}

	fn check_window(&self, settings: &WindowSettings<ByDateTime>) -> Result<(), SdkError> {
		note(self.node, |log| log.checked_sizes.push(settings.fixed_size()));
		match settings.fixed_size() == millis(REFUSED_SIZE) {
			true => Err(SdkError::OperatorError("member_probe refuses a seven second window".to_string())),
			false => Ok(()),
		}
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
		note(self.node, |log| log.extracted_rows += rows.len());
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

impl Emit for Probe {
	type Kinds = NoRolling;

	fn build_output(&self, group: &String, span: WindowSpan<ByDateTime>, value: &f64) -> Option<VolumeOut> {
		Some(VolumeOut {
			group: group.clone(),
			window_start: span.start.to_order(),
			volume: *value,
		})
	}
}

pub fn input_fields() -> Vec<RowShapeField> {
	vec![RowShapeField::of("group", ValueType::Utf8), RowShapeField::of("size", ValueType::Float64)]
}

pub fn input_row(rn: u64, group: &str, at_ms: u64, size: f64) -> CoreRow {
	TestOperatorRowBuilder::new(rn)
		.with_values(vec![Value::Utf8(group.into()), Value::float64(size)])
		.with_fields(input_fields())
		.with_time(DateTime::from_millis(at_ms as i64))
		.build()
}

pub fn window_order(at_ms: u64) -> u64 {
	DateTime::from_millis(at_ms as i64).to_order()
}

pub fn tumbling(size_ms: u64) -> WindowKind {
	WindowKind::Tumbling {
		size: WindowSize::Duration(millis(size_ms)),
	}
}

pub fn single_with(size_ms: u64, drop_ms: u64) -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(tumbling(size_ms), None),
		drop: Some(WithSpan::Duration(millis(drop_ms))),
		forget: None,
	}
}

pub fn members_with(kinds: Vec<WindowKind>, drop_ms: u64) -> ApplyWith {
	let members = kinds
		.into_iter()
		.zip(STATES)
		.map(|(window, state)| MemberWith {
			state,
			window,
			immutable: None,
		})
		.collect();
	ApplyWith {
		windows: Windows::Members(members),
		drop: Some(WithSpan::Duration(millis(drop_ms))),
		forget: None,
	}
}

pub fn group_with(drop_ms: u64) -> ApplyWith {
	members_with(SIZES.into_iter().map(tumbling).collect(), drop_ms)
}

pub fn mounted<D>(
	node: u64,
	with: ApplyWith,
	fields: Vec<RowShapeField>,
) -> Result<InProcessOperatorHarness<D>, SdkError>
where
	D: MountedOperator + OperatorMetadata + 'static,
{
	InProcessOperatorHarnessBuilder::<D>::new()
		.with_node_id(OperatorId(node))
		.with_input_layout(operator_layout(fields).expect("the input layout builds"))
		.with(with)
		.build()
}

pub fn probe(node: u64, with: ApplyWith) -> InProcessOperatorHarness<RowDriver<Probe>> {
	mounted(node, with, input_fields()).expect("the probe driver mounts")
}

pub fn state_keys_of<D>(harness: &InProcessOperatorHarness<D>, operator: OperatorId) -> usize
where
	D: MountedOperator + OperatorMetadata + 'static,
{
	harness.group_state()
		.keys()
		.filter(|key| OperatorStateKey::decode(key).is_some_and(|decoded| decoded.operator == operator))
		.count()
}

pub fn rows_of(layout: &RowLayout, change: &Change) -> Vec<(DiffType, String, u64, f64)> {
	change.diffs
		.iter()
		.flat_map(|diff| {
			let rows = match diff.kind() {
				DiffType::Remove => diff.pre(),
				_ => diff.post(),
			}
			.expect("a diff carries the side its kind names");
			(0..diff.row_count()).map(move |row| {
				(
					diff.kind(),
					read::<String>((layout, rows, row), "group").expect("group"),
					read::<u64>((layout, rows, row), "window_start").expect("window_start"),
					read::<f64>((layout, rows, row), "volume").expect("volume"),
				)
			})
		})
		.collect()
}
