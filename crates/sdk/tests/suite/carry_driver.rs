// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::row::{layout::RowLayout, shape::RowShapeField, view::Row};
use reifydb_core::{
	common::{WindowKind, WindowSize},
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	metrics::heap::HeapSize,
	operator_with::{ApplyWith, Windows, WithSpan},
};
use reifydb_flow_async::{
	operator::state::seal::coord::Coord,
	window::{
		accumulator::invertible::entry_map::EntryMapAccumulator,
		coord::{ByDateTime, ByU8},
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
		windowed::{
			carry::CarryDriver,
			operator::{CarryEmit, WindowedOperator},
		},
	},
	row,
};
use reifydb_testing_chaos::operator::subject::Subject;
use reifydb_testing_sdk::{
	builders::{TestChangeBuilder, TestOperatorRowBuilder, operator_layout},
	in_process::harness::{InProcessOperatorHarness, InProcessOperatorHarnessBuilder},
};
use reifydb_value::{
	config::ExtensionParams,
	factory::time::millis,
	value::{Value, constraint::TypeConstraint, datetime::DateTime, value_type::ValueType},
};

const WINDOW: u64 = 60_000;

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
struct LateOut {
	window_start: u64,
	sum: f64,
	carry_in: f64,
}

row!(LateOut {
	window_start: u64,
	sum: f64,
	carry_in: f64
});

struct LateCarry;

impl OperatorMetadata for LateCarry {
	const NAME: &'static str = "late_carry";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test fixture";
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "window_start",
			type_constraint: TypeConstraint::of(ValueType::Uint64),
			description: "window_start",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "sum",
			type_constraint: TypeConstraint::of(ValueType::Float64),
			description: "sum",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "carry_in",
			type_constraint: TypeConstraint::of(ValueType::Float64),
			description: "carry_in",
			dictionary_of: None,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for LateCarry {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = EntryMapAccumulator<u64, f64>;
	type Output = LateOut;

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

impl CarryEmit for LateCarry {
	type Carry = f64;

	fn build_output(
		&self,
		_group: &String,
		span: WindowSpan<ByDateTime>,
		value: &BTreeMap<u64, f64>,
		prev_carry: Option<&f64>,
	) -> Option<LateOut> {
		(!value.is_empty()).then(|| LateOut {
			window_start: span.start.to_order(),
			sum: value.values().sum(),
			carry_in: prev_carry.copied().unwrap_or(0.0),
		})
	}

	fn carry_forward(&self, value: &BTreeMap<u64, f64>, _prev_carry: Option<&f64>) -> Option<f64> {
		value.last_key_value().map(|(_, v)| *v)
	}
}

fn with(size: u64, drop_span: u64, immutable: u64) -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(millis(size)),
			},
			Some(WithSpan::Duration(millis(immutable))),
		),
		drop: Some(WithSpan::Duration(millis(drop_span))),
		forget: None,
	}
}

fn idle_with(forget: Option<u64>) -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(millis(WINDOW)),
			},
			None,
		),
		drop: Some(WithSpan::Duration(millis(60_000))),
		forget: forget.map(millis),
	}
}

fn insert(rn: u64, ts: u64, price: f64) -> Change {
	insert_group(rn, "BTC", ts, price)
}

fn input_fields() -> Vec<RowShapeField> {
	vec![
		RowShapeField::of("group", ValueType::Utf8),
		RowShapeField::of("ts", ValueType::Uint64),
		RowShapeField::of("price", ValueType::Float64),
	]
}

fn insert_group(rn: u64, group: &str, ts: u64, price: f64) -> Change {
	let row = TestOperatorRowBuilder::new(rn)
		.with_values(vec![Value::Utf8(group.into()), Value::Uint64(ts), Value::float64(price)])
		.with_fields(input_fields())
		.with_time(DateTime::from_millis(ts as i64))
		.build();
	TestChangeBuilder::new().insert(row).build()
}

fn read(layout: &RowLayout, row: &Row, name: &str) -> Value {
	let column = layout.columns().iter().find(|column| column.name == name).unwrap_or_else(|| panic!("{name}"));
	row.value(column.slot)
}

fn published(h: &InProcessOperatorHarness<CarryDriver<LateCarry>>, out: &Change) -> BTreeMap<u64, (f64, f64)> {
	let layout = Subject::output_layout(h).unwrap().expect("carry declares its output columns");
	let mut rows = BTreeMap::new();
	for diff in out.diffs.iter() {
		let Some(post) = diff.post() else {
			continue;
		};
		for row in post.iter() {
			let Value::Uint64(start) = read(&layout, row, "window_start") else {
				panic!("window_start")
			};
			let Value::Float64(sum) = read(&layout, row, "sum") else {
				panic!("sum")
			};
			let Value::Float64(carry_in) = read(&layout, row, "carry_in") else {
				panic!("carry_in")
			};
			rows.insert(start, (f64::from(sum), f64::from(carry_in)));
		}
	}
	rows
}

fn window_order(millis: u64) -> u64 {
	DateTime::from_millis(millis as i64).to_order()
}

#[test]
fn a_late_row_inside_drop_lands_in_a_window_older_than_immutable() {
	// The view admits any row from the first admitted instant on, so folding a window on immutable alone loses it.
	let mut h = InProcessOperatorHarnessBuilder::<CarryDriver<LateCarry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(with(WINDOW, 60_000, 59_000))
		.build()
		.expect("harness");
	h.apply(insert(1, 0, 10.0)).expect("apply");
	h.apply(insert(2, 70_000, 5.0)).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(70_000)).expect("advance flow watermark");

	let out = h.apply(insert(3, 50_000, 99.0)).expect("apply");

	let rows = published(&h, &out);
	assert_eq!(
		rows.get(&window_order(0)).map(|(sum, _)| *sum),
		Some(109.0),
		"the late row is 20s inside drop, so window 0 must take it and republish, got {rows:?}"
	);
	assert_eq!(
		rows.get(&window_order(WINDOW)).map(|(_, carry_in)| *carry_in),
		Some(99.0),
		"window 0's new close must carry into the live window after it, got {rows:?}"
	);
}

#[test]
fn a_carry_view_with_immutable_stays_bounded_while_the_flow_watermark_tracks_the_feed() {
	// Admitting late rows must not unbound state: windows the first admitted instant has passed must still fold.
	let feed = |windows: u64| {
		let mut h = InProcessOperatorHarnessBuilder::<CarryDriver<LateCarry>>::new()
			.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
			.with(with(60, 60, 59))
			.build()
			.expect("harness");
		for i in 0..windows {
			let ts = i * 60;
			h.apply(insert(i + 1, ts, i as f64)).expect("apply");
			h.advance_flow_watermark(DateTime::from_millis(ts as i64)).expect("advance flow watermark");
		}
		h.group_state().len()
	};

	let (short, long) = (feed(20), feed(40));

	assert!(
		long <= short + 2,
		"twice the windows must not mean more state: 20 windows left {short} rows, 40 left {long}"
	);
	assert!(long < 20, "40 windows past a one-window drop must leave few rows, but left {long}");
}

fn idle_harness(forget: Option<u64>) -> InProcessOperatorHarness<CarryDriver<LateCarry>> {
	InProcessOperatorHarnessBuilder::<CarryDriver<LateCarry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(idle_with(forget))
		.build()
		.expect("harness")
}

#[test]
fn a_time_carry_builds_with_a_forget() {
	// Carry is the one windowed driver with idle state to free, so it must never refuse a forget.
	InProcessOperatorHarnessBuilder::<CarryDriver<LateCarry>>::new()
		.with(idle_with(Some(3_600_000)))
		.build()
		.expect("a time carry must accept a forget");
}

fn carry_in_of(h: &InProcessOperatorHarness<CarryDriver<LateCarry>>, out: &Change, window: u64) -> Option<f64> {
	published(h, out).get(&window_order(window)).map(|(_, carry_in)| *carry_in)
}

#[test]
fn a_group_idle_past_window_and_drop_carries_its_close_into_its_next_window() {
	// Dropping an idle group's meta loses its sealed carry, so a gap-filling operator would re-warm from nothing.
	let mut h = idle_harness(None);
	h.apply(insert(1, 0, 10.0)).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(600_000)).expect("advance flow watermark");

	let out = h.apply(insert(2, 660_000, 5.0)).expect("apply");

	assert_eq!(
		carry_in_of(&h, &out, 660_000),
		Some(10.0),
		"the window after the gap must carry in the close before it"
	);
}

#[test]
fn a_forget_frees_an_idle_group_only_once_it_is_idle_past_the_first_admitted_instant_by_more_than_forget() {
	// Freeing at the first admitted instant would lose the carry forget keeps, and never freeing leaks it.
	let mut within = idle_harness(Some(300_000));
	within.apply(insert(1, 0, 10.0)).expect("apply");
	within.advance_flow_watermark(DateTime::from_millis(400_000)).expect("advance flow watermark");
	let kept = within.apply(insert(2, 420_000, 5.0)).expect("apply");

	let mut past = idle_harness(Some(300_000));
	past.apply(insert(1, 0, 10.0)).expect("apply");
	past.advance_flow_watermark(DateTime::from_millis(600_000)).expect("advance flow watermark");
	let dropped = past.apply(insert(2, 660_000, 5.0)).expect("apply");

	assert_eq!(
		carry_in_of(&within, &kept, 420_000),
		Some(10.0),
		"idle by less than the forget past the first admitted instant keeps the carry"
	);
	assert_eq!(
		carry_in_of(&past, &dropped, 660_000),
		Some(0.0),
		"idle by more than the forget past the first admitted instant frees it"
	);
}

#[test]
fn a_seal_backlog_larger_than_one_batch_is_drained_by_the_seal_timer_alone() {
	// The driver must re-arm the seal timer while windows are still due, otherwise a backlog past one batch waits
	// for the next row.
	let sealed_by_timers = |pairs: u64| {
		let mut h = idle_harness(None);
		for pair in 0..pairs {
			h.apply(insert_group(pair + 1, &format!("P{pair}"), 0, 10.0)).expect("apply");
		}
		let open = h.snapshot_state().len();
		h.advance_flow_watermark(DateTime::from_millis(200_000)).expect("advance flow watermark");
		(open, h.snapshot_state().len())
	};

	let (within_open, within_left) = sealed_by_timers(200);
	let (past_open, past_left) = sealed_by_timers(300);

	assert!(within_left < within_open, "precondition: a backlog within one batch must seal and free rows");
	assert!(past_open > within_open, "precondition: more pairs must hold more open rows");
	assert_eq!(
		past_left - within_left,
		100,
		"a sealed pair keeps one row, so 100 more pairs must leave 100 more rows: 200 left {within_left}, \
		 300 left {past_left}"
	);
}

#[test]
fn a_forget_bounds_the_state_left_by_groups_that_went_idle() {
	// Without the forget every idle group keeps a meta forever, so state grows with groups seen.
	let feed = |groups: u64, forget: Option<u64>| {
		let mut h = idle_harness(forget);
		for g in 0..groups {
			h.apply(insert_group(g + 1, &format!("G{g}"), 0, 10.0)).expect("apply");
		}
		h.advance_flow_watermark(DateTime::from_millis(3_600_000)).expect("advance flow watermark");
		h.snapshot_state().len()
	};

	let (short, long) = (feed(10, Some(300_000)), feed(40, Some(300_000)));
	let (kept_short, kept_long) = (feed(10, None), feed(40, None));

	assert_eq!(
		long, short,
		"with forget idle groups must leave nothing per group: 10 left {short}, 40 left {long}"
	);
	assert!(
		kept_long >= kept_short + 30,
		"without forget every idle group keeps its meta: 10 left {kept_short}, 40 left {kept_long}"
	);
}

struct SlotCarry;

impl OperatorMetadata for SlotCarry {
	const NAME: &'static str = "slot_carry";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test fixture";
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for SlotCarry {
	type Coord = ByU8;
	type GroupKey = String;
	type Accumulator = EntryMapAccumulator<u64, f64>;
	type Output = LateOut;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn coord(&self, _cols: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByU8>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn extract(
		&self,
		_ctx: &mut impl GuestContext<Windowed>,
		_cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(String, (u64, f64))>>, SdkError> {
		Ok(vec![None; rows.len()])
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByU8>) -> EntryMapAccumulator<u64, f64> {
		EntryMapAccumulator::default()
	}
}

impl CarryEmit for SlotCarry {
	type Carry = f64;

	fn build_output(
		&self,
		_group: &String,
		_span: WindowSpan<ByU8>,
		_value: &BTreeMap<u64, f64>,
		_prev_carry: Option<&f64>,
	) -> Option<LateOut> {
		None
	}

	fn carry_forward(&self, _value: &BTreeMap<u64, f64>, _prev_carry: Option<&f64>) -> Option<f64> {
		None
	}
}

#[test]
fn a_slot_carry_refuses_a_forget_it_cannot_measure() {
	// A forget is a duration and a slot window has no clock, so accepting it would bound nothing.
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			None,
		),
		drop: Some(WithSpan::Slots(2)),
		forget: Some(millis(60_000)),
	};

	let Err(err) = InProcessOperatorHarnessBuilder::<CarryDriver<SlotCarry>>::new().with(with).build() else {
		panic!("a slot carry must refuse a forget");
	};

	assert!(err.to_string().contains("FLOW_080"), "expected FLOW_080, got: {err}");
}

#[test]
fn a_slot_carry_refuses_a_window_that_nothing_closes() {
	// Without drop or immutable no slot window ever closes, so every window row would stay for the life of the
	// flow.
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			None,
		),
		drop: None,
		forget: None,
	};

	let Err(err) = InProcessOperatorHarnessBuilder::<CarryDriver<SlotCarry>>::new().with(with).build() else {
		panic!("a slot carry must refuse a window that never closes");
	};

	assert!(err.to_string().contains("FLOW_101"), "expected FLOW_101, got: {err}");
}

#[test]
fn a_slot_carry_with_only_an_immutable_is_built() {
	// An immutable closes windows by the group's own newest one, so refusing it would reject a bounded flow.
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Slots(10),
			},
			Some(WithSpan::Slots(3)),
		),
		drop: None,
		forget: None,
	};

	assert!(InProcessOperatorHarnessBuilder::<CarryDriver<SlotCarry>>::new().with(with).build().is_ok());
}
