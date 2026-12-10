// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Shared fixtures, shapes, samplers and config matrices for the windowed operator
//! differential-chaos suite.
//!
//! Each fixture implements the windowed operator traits, so its accumulator oracle can
//! simulate it and the driver can run it through the `ChaosHarness`, and mirrors the in-crate
//! unit-test fixtures so both suites exercise the same code paths.

#![allow(dead_code)]

use std::collections::BTreeMap;

use reifydb_codec::row::shape::{RowFamily, RowShape, RowShapeField};
use reifydb_core::{
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	metrics::heap::HeapSize,
	operator_with::ApplyWith,
};
use reifydb_flow_async::{
	operator::state::{
		immutable::{endpoint::ImmutableEndpoint, max::ImmutableMax, min::ImmutableMin},
		seal::{coord::Coord, domain::SealDomain},
	},
	window::{
		accumulator::{
			Contribution, Contributions, MergeAccumulator, WindowAccumulator,
			invertible::{
				entry_map::EntryMapAccumulator, keyed::KeyedInvertibleAccumulator, moments::Moments,
				multiset::Multiset, ordf64::OrdF64,
			},
			one,
		},
		coord::ByDateTime,
		settings::WindowSettings,
		span::WindowSpan,
	},
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		OperatorMetadata,
		column::operator::OperatorColumn,
		context::{GuestContext, Windowed},
		view::{ColumnsView, RowView},
		windowed::operator::{AllKinds, CarryEmit, Emit, NoRolling, WindowedOperator},
	},
	row,
};
use reifydb_testing_chaos::operator::scenario::{BatchSize, Scenario, SupportedOps};
use reifydb_testing_sdk::chaos::strategy::{ColumnSampler, samplers};
use reifydb_value::{
	config::ExtensionParams,
	factory::time::{at_millis, millis},
	value::{Value, constraint::TypeConstraint, value_type::ValueType},
};

pub const WINDOW: u64 = 60;
/// Held below WINDOW so aging is reachable inside a single window.
pub const OHLCV_IMMUTABLE: u64 = 20;
pub const ROLLING_CAPACITY: usize = 3;
/// Event times are sampled far finer than this, so flooring genuinely collapses rows into buckets.
pub const ROLLING_BUCKET: u64 = 10;
/// Replayed for every config so a failure names a reproducible run.
pub const SEEDS: [u64; 6] = [1, 7, 42, 99, 12_345, 2_024];

pub fn settings(with: &ApplyWith) -> WindowSettings<ByDateTime> {
	<ByDateTime as SealDomain>::window_settings_of(with).expect("valid window settings")
}

/// One event per Change, so the operator snapshots per single diff.
pub fn baseline(steps: u32, ops: SupportedOps) -> Scenario {
	Scenario::mixed(steps)
		.with_ops(ops)
		.with_live_max(40)
		.with_batch(BatchSize::Constant(1))
		.with_duplicate_update_burst(0.0)
		.with_update_as_remove_insert(0.0)
}

/// Multi-event batches plus both adversarial primitives; this is the configuration that
/// reaches the double-count-on-Update bug class.
pub fn full_chaos(steps: u32) -> Scenario {
	Scenario::mixed(steps)
		.with_ops(SupportedOps::all())
		.with_live_max(30)
		.with_batch(BatchSize::Geometric {
			p: 0.4,
			max: 8,
		})
		.with_duplicate_update_burst(0.6)
		.with_update_as_remove_insert(0.4)
}

/// Draws `none` roughly a quarter of the time, so operator and oracle have to agree on
/// skipping rows whose measured column is missing.
pub fn maybe_none_f64(lo: f64, hi: f64) -> ColumnSampler {
	samplers::select(&[
		Value::float64(lo),
		Value::float64((lo + hi) / 2.0),
		Value::float64(hi),
		Value::none_of(ValueType::Float64),
	])
}

/// The probe's identity must be absent from `initial`, or the round-trip proves nothing.
pub fn assert_add_remove_is_inverse<A: WindowAccumulator>(initial: &[Contribution<A>], probe: Contribution<A>) {
	let mut accumulator = A::default();
	for c in initial {
		accumulator.add(one::<A::Contributions>(c.clone()).slice());
	}
	let before = accumulator.finalize();
	let probe = one::<A::Contributions>(probe);
	accumulator.add(probe.slice());
	accumulator.remove(probe.slice());
	assert_eq!(accumulator.finalize(), before, "add then remove must restore finalize()");
}

/// Only valid for commutative families: the multiset, not the order, decides `finalize()`.
pub fn assert_order_independent<A: WindowAccumulator>(contributions: &[Contribution<A>]) {
	let mut forward = A::default();
	for c in contributions {
		forward.add(one::<A::Contributions>(c.clone()).slice());
	}
	let mut backward = A::default();
	for c in contributions.iter().rev() {
		backward.add(one::<A::Contributions>(c.clone()).slice());
	}
	assert_eq!(forward.finalize(), backward.finalize(), "finalize() must be order-independent");
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, Default, HeapSize)]
pub struct VolumeAccumulator {
	moments: Moments,
}

impl WindowAccumulator for VolumeAccumulator {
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

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub struct VolumeOut {
	pub group: String,
	pub window_start: u64,
	pub volume: f64,
}

row!(VolumeOut {
	group: String,
	window_start: u64,
	volume: f64
});

pub struct VolumeTumbling;

impl OperatorMetadata for VolumeTumbling {
	const NAME: &'static str = "operator_test_volume";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "chaos fixture: invertible volume sum";
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "group",
			type_constraint: TypeConstraint::unconstrained(ValueType::Utf8),
			description: "group",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "window_start",
			type_constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			description: "window_start",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "volume",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "volume",
			dictionary_of: None,
			optional: false,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for VolumeTumbling {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = VolumeAccumulator;
	type Output = VolumeOut;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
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
						let (Some(group), Some(size)) = (row.utf8("group")?, row.f64("size")?)
						else {
							return Ok(None);
						};
						Ok(Some((group.to_string(), size)))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> VolumeAccumulator {
		VolumeAccumulator::default()
	}
}

impl Emit for VolumeTumbling {
	type Kinds = NoRolling;

	fn build_output(&self, group: &String, span: WindowSpan<ByDateTime>, value: &OrdF64) -> Option<VolumeOut> {
		Some(VolumeOut {
			group: group.clone(),
			window_start: span.start.to_order(),
			volume: value.get(),
		})
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, Default, HeapSize)]
pub struct MinAccumulator {
	values: Multiset<OrdF64>,
}

impl WindowAccumulator for MinAccumulator {
	type Contributions = Vec<OrdF64>;
	type Output = OrdF64;

	fn add(&mut self, contributions: &[OrdF64]) {
		for contribution in contributions {
			self.values.add(*contribution);
		}
	}

	fn remove(&mut self, contributions: &[OrdF64]) {
		for contribution in contributions {
			self.values.remove(contribution);
		}
	}

	fn finalize(&self) -> Option<OrdF64> {
		self.values.min().copied()
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub struct MinOut {
	pub group: String,
	pub window_start: u64,
	pub min: f64,
}

row!(MinOut {
	group: String,
	window_start: u64,
	min: f64
});

pub struct MinTumbling;

impl OperatorMetadata for MinTumbling {
	const NAME: &'static str = "operator_test_min";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "chaos fixture: removal-safe min over a multiset";
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "group",
			type_constraint: TypeConstraint::unconstrained(ValueType::Utf8),
			description: "group",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "window_start",
			type_constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			description: "window_start",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "min",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "min",
			dictionary_of: None,
			optional: false,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for MinTumbling {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = MinAccumulator;
	type Output = MinOut;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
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
	) -> Result<Vec<Option<(String, OrdF64)>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<(String, OrdF64)>, SdkError> {
						let (Some(group), Some(size)) = (row.utf8("group")?, row.f64("size")?)
						else {
							return Ok(None);
						};
						let Some(size) = OrdF64::new(size) else {
							return Ok(None);
						};
						Ok(Some((group.to_string(), size)))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> MinAccumulator {
		MinAccumulator::default()
	}
}

impl Emit for MinTumbling {
	type Kinds = NoRolling;

	fn build_output(&self, group: &String, span: WindowSpan<ByDateTime>, value: &OrdF64) -> Option<MinOut> {
		Some(MinOut {
			group: group.clone(),
			window_start: span.start.to_order(),
			min: value.get(),
		})
	}
}

/// Open/high/low/close over a bounded-drop window. The slot drives aging, so events more
/// than `OHLCV_IMMUTABLE` behind the window high-water mark into the O(1) scalar.
#[reifydb_macro::operator_state]
#[derive(Clone, Debug, HeapSize)]
pub struct OhlcvAcc {
	high: ImmutableMax<ByDateTime, OrdF64>,
	low: ImmutableMin<ByDateTime, OrdF64>,
	ends: ImmutableEndpoint<ByDateTime, OrdF64>,
}

impl Default for OhlcvAcc {
	fn default() -> Self {
		Self {
			high: ImmutableMax::immutable(millis(OHLCV_IMMUTABLE)),
			low: ImmutableMin::immutable(millis(OHLCV_IMMUTABLE)),
			ends: ImmutableEndpoint::immutable(millis(OHLCV_IMMUTABLE)),
		}
	}
}

#[derive(Clone, Debug, PartialEq)]
pub struct OhlcvValue {
	pub open: OrdF64,
	pub high: OrdF64,
	pub low: OrdF64,
	pub close: OrdF64,
}

impl WindowAccumulator for OhlcvAcc {
	type Contributions = Vec<(ByDateTime, OrdF64)>;
	type Output = OhlcvValue;

	fn add(&mut self, contributions: &[(ByDateTime, OrdF64)]) {
		self.high.add(contributions);
		self.low.add(contributions);
		self.ends.add(contributions);
	}

	fn remove(&mut self, contributions: &[(ByDateTime, OrdF64)]) {
		self.high.remove(contributions);
		self.low.remove(contributions);
		self.ends.remove(contributions);
	}

	fn finalize(&self) -> Option<OhlcvValue> {
		let high = self.high.finalize()?;
		let low = self.low.finalize()?;
		let (open, close) = self.ends.finalize()?;
		Some(OhlcvValue {
			open,
			high,
			low,
			close,
		})
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub struct OhlcvOut {
	pub group: String,
	pub window_start: u64,
	pub open: f64,
	pub high: f64,
	pub low: f64,
	pub close: f64,
}

row!(OhlcvOut {
	group: String,
	window_start: u64,
	open: f64,
	high: f64,
	low: f64,
	close: f64
});

pub struct OhlcvImmutableTumbling;

impl OperatorMetadata for OhlcvImmutableTumbling {
	const NAME: &'static str = "operator_test_ohlcv_immutable";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "chaos fixture: immutable OHLCV with bounded drop";
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "group",
			type_constraint: TypeConstraint::unconstrained(ValueType::Utf8),
			description: "group",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "window_start",
			type_constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			description: "window_start",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "open",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "open",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "high",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "high",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "low",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "low",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "close",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "close",
			dictionary_of: None,
			optional: false,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for OhlcvImmutableTumbling {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = OhlcvAcc;
	type Output = OhlcvOut;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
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
	) -> Result<Vec<Option<(String, (ByDateTime, OrdF64))>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<(String, (ByDateTime, OrdF64))>, SdkError> {
						let (Some(group), Some(slot), Some(price)) =
							(row.utf8("group")?, row.u64("slot")?, row.f64("price")?)
						else {
							return Ok(None);
						};
						let Some(price) = OrdF64::new(price) else {
							return Ok(None);
						};
						Ok(Some((
							group.to_string(),
							(ByDateTime(at_millis(slot as i64)), price),
						)))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> OhlcvAcc {
		OhlcvAcc::default()
	}
}

impl Emit for OhlcvImmutableTumbling {
	type Kinds = NoRolling;

	fn build_output(&self, group: &String, span: WindowSpan<ByDateTime>, value: &OhlcvValue) -> Option<OhlcvOut> {
		Some(OhlcvOut {
			group: group.clone(),
			window_start: span.start.to_order(),
			open: value.open.get(),
			high: value.high.get(),
			low: value.low.get(),
			close: value.close.get(),
		})
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, Default, HeapSize)]
pub struct WindowSum {
	moments: Moments,
	folded: u32,
}

impl WindowSum {
	fn panes(&self) -> u32 {
		// Without the folded count a merged accumulator would report one window whatever it holds.
		if self.folded > 0 {
			self.folded
		} else {
			u32::from(!self.moments.is_empty())
		}
	}
}

impl WindowAccumulator for WindowSum {
	type Contributions = Vec<f64>;
	type Output = (f64, u32);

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

	fn finalize(&self) -> Option<(f64, u32)> {
		(!self.moments.is_empty()).then(|| (self.moments.sum(), self.panes()))
	}
}

impl MergeAccumulator for WindowSum {
	fn merge(&mut self, other: &Self) {
		self.folded = self.panes() + other.panes();
		self.moments.merge(&other.moments);
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub struct RollingOut {
	pub group: String,
	pub rolling_sum: f64,
	pub windows: u32,
}

row!(RollingOut {
	group: String,
	rolling_sum: f64,
	windows: u32
});

pub struct RollingSum;

impl OperatorMetadata for RollingSum {
	const NAME: &'static str = "operator_test_rolling_sum";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "chaos fixture: rolling sum over last N windows";
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "group",
			type_constraint: TypeConstraint::unconstrained(ValueType::Utf8),
			description: "group",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "rolling_sum",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "rolling_sum",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "windows",
			type_constraint: TypeConstraint::unconstrained(ValueType::Uint32),
			description: "windows",
			dictionary_of: None,
			optional: false,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for RollingSum {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = WindowSum;
	type Output = RollingOut;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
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
						let (Some(group), Some(value)) =
							(row.utf8("group")?, row.f64("value")?)
						else {
							return Ok(None);
						};
						Ok(Some((group.to_string(), value)))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> WindowSum {
		WindowSum::default()
	}
}

impl Emit for RollingSum {
	type Kinds = AllKinds;

	fn build_output(
		&self,
		group: &String,
		_span: WindowSpan<ByDateTime>,
		value: &(f64, u32),
	) -> Option<RollingOut> {
		Some(RollingOut {
			group: group.clone(),
			rolling_sum: value.0,
			windows: value.1,
		})
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub struct TopOut {
	pub group: String,
	pub rank: u32,
	pub trader: u64,
	pub volume: f64,
}

row!(TopOut {
	group: String,
	rank: u32,
	trader: u64,
	volume: f64
});

pub struct TopVolumeRollingTopK;

impl OperatorMetadata for TopVolumeRollingTopK {
	const NAME: &'static str = "operator_test_top_volume";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "chaos fixture: rolling top-2 volume by trader";
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "group",
			type_constraint: TypeConstraint::unconstrained(ValueType::Utf8),
			description: "group",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "rank",
			type_constraint: TypeConstraint::unconstrained(ValueType::Uint32),
			description: "rank",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "trader",
			type_constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			description: "trader",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "volume",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "volume",
			dictionary_of: None,
			optional: false,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for TopVolumeRollingTopK {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = KeyedInvertibleAccumulator<u64, Moments>;
	type Output = BTreeMap<u32, TopOut>;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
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
	) -> Result<Vec<Option<(String, (u64, f64))>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<(String, (u64, f64))>, SdkError> {
						let (Some(group), Some(trader), Some(volume)) =
							(row.utf8("group")?, row.u64("trader")?, row.f64("volume")?)
						else {
							return Ok(None);
						};
						Ok(Some((group.to_string(), (trader, volume))))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> KeyedInvertibleAccumulator<u64, Moments> {
		KeyedInvertibleAccumulator::default()
	}
}

impl Emit for TopVolumeRollingTopK {
	type Kinds = AllKinds;

	fn build_output(
		&self,
		group: &String,
		_span: WindowSpan<ByDateTime>,
		value: &BTreeMap<u64, Moments>,
	) -> Option<BTreeMap<u32, TopOut>> {
		let mut ranked: Vec<(u64, f64)> =
			value.iter().map(|(trader, moments)| (*trader, moments.sum())).collect();
		ranked.sort_by(|a, b| {
			b.1.partial_cmp(&a.1).unwrap_or(std::cmp::Ordering::Equal).then_with(|| a.0.cmp(&b.0))
		});
		let mut out = BTreeMap::new();
		for (i, (trader, volume)) in ranked.into_iter().take(2).enumerate() {
			let rank = (i as u32) + 1;
			out.insert(
				rank,
				TopOut {
					group: group.clone(),
					rank,
					trader,
					volume,
				},
			);
		}
		Some(out)
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub struct CarryOut {
	pub group: String,
	pub window_start: u64,
	pub sum: f64,
	pub carry_in: f64,
	pub has_carry: bool,
}

row!(CarryOut {
	group: String,
	window_start: u64,
	sum: f64,
	carry_in: f64,
	has_carry: bool
});

pub struct TwapCarry;

impl OperatorMetadata for TwapCarry {
	const NAME: &'static str = "operator_test_carry";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "chaos fixture: tumbling carry-forward";
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "group",
			type_constraint: TypeConstraint::unconstrained(ValueType::Utf8),
			description: "group",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "window_start",
			type_constraint: TypeConstraint::unconstrained(ValueType::Uint64),
			description: "window_start",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "sum",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "sum",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "carry_in",
			type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
			description: "carry_in",
			dictionary_of: None,
			optional: false,
		},
		OperatorColumn {
			name: "has_carry",
			type_constraint: TypeConstraint::unconstrained(ValueType::Bool),
			description: "has_carry",
			dictionary_of: None,
			optional: false,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for TwapCarry {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = EntryMapAccumulator<u64, f64>;
	type Output = CarryOut;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(TwapCarry)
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
	) -> Result<Vec<Option<(String, (u64, f64))>>, SdkError> {
		rows.iter()
			.map(|&i| {
				cols.row(i)
					.as_ref()
					.map(|row| -> Result<Option<(String, (u64, f64))>, SdkError> {
						let (Some(group), Some(ts), Some(price)) =
							(row.utf8("group")?, row.u64("ts")?, row.f64("price")?)
						else {
							return Ok(None);
						};
						Ok(Some((group.to_string(), (ts, price))))
					})
					.transpose()
					.map(Option::flatten)
			})
			.collect()
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> EntryMapAccumulator<u64, f64> {
		EntryMapAccumulator::default()
	}
}

impl CarryEmit for TwapCarry {
	type Carry = f64;

	fn build_output(
		&self,
		group: &String,
		span: WindowSpan<ByDateTime>,
		value: &BTreeMap<u64, f64>,
		prev_carry: Option<&f64>,
	) -> Option<CarryOut> {
		(!value.is_empty()).then(|| CarryOut {
			group: group.clone(),
			window_start: span.start.to_order(),
			sum: value.values().sum(),
			carry_in: prev_carry.copied().unwrap_or(0.0),
			has_carry: prev_carry.is_some(),
		})
	}

	fn carry_forward(&self, value: &BTreeMap<u64, f64>, _prev_carry: Option<&f64>) -> Option<f64> {
		value.last_key_value().map(|(_, v)| *v)
	}
}

pub fn tumbling_shape(none_values: bool) -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::unconstrained("group", ValueType::Utf8),
			RowShapeField::unconstrained("slot", ValueType::Uint64),
			RowShapeField::unconstrained("size", sampled_type(none_values, ValueType::Float64)),
		],
	)
}

pub fn ohlcv_shape(none_values: bool) -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::unconstrained("group", ValueType::Utf8),
			RowShapeField::unconstrained("slot", ValueType::Uint64),
			RowShapeField::unconstrained("price", sampled_type(none_values, ValueType::Float64)),
		],
	)
}

pub fn rolling_shape(none_values: bool) -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::unconstrained("group", ValueType::Utf8),
			RowShapeField::unconstrained("ts", ValueType::Uint64),
			RowShapeField::unconstrained("value", sampled_type(none_values, ValueType::Float64)),
		],
	)
}

pub fn rolling_top_k_shape(none_values: bool) -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::unconstrained("group", ValueType::Utf8),
			RowShapeField::unconstrained("ts", ValueType::Uint64),
			RowShapeField::unconstrained("trader", ValueType::Uint64),
			RowShapeField::unconstrained("volume", sampled_type(none_values, ValueType::Float64)),
		],
	)
}

pub fn carry_shape(none_values: bool) -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			RowShapeField::unconstrained("group", ValueType::Utf8),
			RowShapeField::unconstrained("ts", ValueType::Uint64),
			RowShapeField::unconstrained("price", sampled_type(none_values, ValueType::Float64)),
		],
	)
}

fn sampled_type(none_values: bool, ty: ValueType) -> ValueType {
	// A sampler that yields none must feed a column declared optional, or the declared-optional guard refuses the
	// row.
	match none_values {
		true => ValueType::Option(Box::new(ty)),
		false => ty,
	}
}

fn field(name: &str, ty: ValueType) -> RowShapeField {
	RowShapeField::unconstrained(name, ty)
}

/// Output shapes only need to carry the `output_key` columns; the harness materializes the
/// operator's real emitted columns. The rest is spelled out here for the reader.
pub fn volume_out_shape() -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			field("group", ValueType::Utf8),
			field("window_start", ValueType::Uint64),
			field("volume", ValueType::Float64),
		],
	)
}

pub fn minimum_out_shape() -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			field("group", ValueType::Utf8),
			field("window_start", ValueType::Uint64),
			field("min", ValueType::Float64),
		],
	)
}

pub fn ohlcv_out_shape() -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			field("group", ValueType::Utf8),
			field("window_start", ValueType::Uint64),
			field("open", ValueType::Float64),
			field("high", ValueType::Float64),
			field("low", ValueType::Float64),
			field("close", ValueType::Float64),
		],
	)
}

pub fn rolling_out_shape() -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			field("group", ValueType::Utf8),
			field("rolling_sum", ValueType::Float64),
			field("windows", ValueType::Uint32),
		],
	)
}

pub fn top_out_shape() -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			field("group", ValueType::Utf8),
			field("rank", ValueType::Uint32),
			field("trader", ValueType::Uint64),
			field("volume", ValueType::Float64),
		],
	)
}

pub fn carry_out_shape() -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			field("group", ValueType::Utf8),
			field("window_start", ValueType::Uint64),
			field("sum", ValueType::Float64),
			field("carry_in", ValueType::Float64),
			field("has_carry", ValueType::Bool),
		],
	)
}

pub fn velocity_out_shape() -> RowShape {
	RowShape::new(
		RowFamily::Table,
		vec![
			field("group", ValueType::Utf8),
			field("recent", ValueType::Float64),
			field("baseline", ValueType::Float64),
			field("windows", ValueType::Uint32),
		],
	)
}
