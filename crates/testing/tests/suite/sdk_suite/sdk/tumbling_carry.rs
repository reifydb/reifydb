// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::row::shape::RowShapeField;
use reifydb_flow_window::{
	accumulator::invertible::entry_map::EntryMapAccumulator, coord::ByDateTime, settings::WindowSettings,
	span::WindowSpan, state::seal::coord::Coord,
};
use reifydb_model::{
	common::{OnEmpty, WindowKind, WindowSize},
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	key::operator::state::KeyspaceId,
	metrics::heap::HeapSize,
	operator_with::{ApplyWith, Windows, WithSpan},
	state::timer::TimerKind,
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
use reifydb_testing::{
	chaos::operator::event::Row as CoreRow,
	sdk::{
		builders::{TestChangeBuilder, TestOperatorRowBuilder, operator_layout},
		in_process::harness::{InProcessOperatorHarness, builder::InProcessOperatorHarnessBuilder},
	},
};
use reifydb_value::{
	config::ExtensionParams,
	factory::time::millis,
	value::{Value, constraint::TypeConstraint, datetime::DateTime, diff_type::DiffType, value_type::ValueType},
};

use crate::sdk_suite::sdk::{output_layout, read};

// A TWAP-shaped fixture that isolates the carry rotation. `carry_in` echoes the prior
// window's closing observation, so assertions here are about the rotation and not the
// integral math, which the operator's own tests cover.

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
struct CarryOut {
	group: String,
	window_start: u64,
	sum: f64,
	carry_in: f64,
	has_carry: bool,
}

row!(CarryOut {
	group: String,
	window_start: u64,
	sum: f64,
	carry_in: f64,
	has_carry: bool
});

struct TestCarry;

impl OperatorMetadata for TestCarry {
	const NAME: &'static str = "test_carry";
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
		OperatorColumn {
			name: "has_carry",
			type_constraint: TypeConstraint::of(ValueType::Bool),
			description: "has_carry",
			dictionary_of: None,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for TestCarry {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = EntryMapAccumulator<u64, f64>;
	type Output = CarryOut;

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

impl CarryEmit for TestCarry {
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

fn input_fields() -> Vec<RowShapeField> {
	vec![
		RowShapeField::of("group", ValueType::Utf8),
		RowShapeField::of("ts", ValueType::Uint64),
		RowShapeField::of("price", ValueType::Float64),
	]
}

fn window_order(millis: u64) -> u64 {
	DateTime::from_millis(millis as i64).to_order()
}

fn input_row(rn: u64, group: &str, ts: u64, price: f64) -> CoreRow {
	// The window coordinate IS #time now - the operator no longer returns one - so `ts` is
	// stamped as the row's time and kept as a column only because the accumulator keys its
	// kept observations by it. An unstamped row would sit at the epoch and every window
	// here would silently collapse into one bucket.
	TestOperatorRowBuilder::new(rn)
		.with_values(vec![Value::Utf8(group.into()), Value::Uint64(ts), Value::float64(price)])
		.with_fields(input_fields())
		.with_time(DateTime::from_millis(ts as i64))
		.build()
}

fn window_with() -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(millis(60)),
			},
			None,
		),
		drop: Some(WithSpan::Duration(millis(3_600_000))),
		forget: None,
	}
}

fn sealed_with() -> ApplyWith {
	ApplyWith {
		windows: Windows::Single(
			WindowKind::Tumbling {
				size: WindowSize::Duration(millis(60)),
			},
			None,
		),
		drop: Some(WithSpan::Duration(millis(60))),
		forget: None,
	}
}

#[test]
fn first_window_has_no_carry() {
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let out = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 10.0))
			.insert(input_row(2, "BTC", 30, 20.0))
			.build())
		.expect("apply");
	let r = (&layout, out.diffs[0].post().expect("post"), 0);
	assert_eq!(read::<u64>(r, "window_start"), Some(window_order(0)));
	assert_eq!(read::<f64>(r, "sum"), Some(30.0));
	assert_eq!(read::<bool>(r, "has_carry"), Some(false), "first window has no prior close to carry in");
	assert_eq!(read::<f64>(r, "carry_in"), Some(0.0));
}

#[test]
fn remove_empties_window_emits_remove() {
	// Emptying a window has to withdraw the previously emitted row; leaking a ghost row is
	// what breaks reorg retraction.
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().remove(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1);
	assert_eq!(out.diffs[0].kind(), DiffType::Remove);
	let r = (&layout, out.diffs[0].pre().expect("remove pre"), 0);
	assert_eq!(read::<u64>(r, "window_start"), Some(window_order(0)));
	assert_eq!(read::<f64>(r, "sum"), Some(10.0));
}

#[test]
fn second_window_carries_in_prior_window_close() {
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	// The window closes on the largest ts, so 20 is what the next window must carry.
	let _ = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 10.0))
			.insert(input_row(2, "BTC", 30, 20.0))
			.build())
		.expect("apply");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(3, "BTC", 70, 5.0)).build()).expect("apply");
	let r = (&layout, out.diffs[0].post().expect("post"), 0);
	assert_eq!(read::<u64>(r, "window_start"), Some(window_order(60)));
	assert_eq!(read::<f64>(r, "sum"), Some(5.0));
	assert_eq!(read::<bool>(r, "has_carry"), Some(true));
	assert_eq!(read::<f64>(r, "carry_in"), Some(20.0), "carry rotated from the closed window's last observation");
}

#[test]
fn carry_rotates_across_three_windows_in_one_batch() {
	// Windows opened in one batch must still rotate the carry in window order, not batch order.
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let out = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 10.0))
			.insert(input_row(2, "BTC", 60, 20.0))
			.insert(input_row(3, "BTC", 120, 30.0))
			.build())
		.expect("apply");
	let post = out.diffs[0].post().expect("post");
	assert_eq!(post.len(), 3);
	let w0 = (&layout, post, 0);
	assert_eq!(read::<u64>(w0, "window_start"), Some(window_order(0)));
	assert_eq!(read::<bool>(w0, "has_carry"), Some(false));
	let w60 = (&layout, post, 1);
	assert_eq!(read::<u64>(w60, "window_start"), Some(window_order(60)));
	assert_eq!(read::<f64>(w60, "carry_in"), Some(10.0));
	let w120 = (&layout, post, 2);
	assert_eq!(read::<u64>(w120, "window_start"), Some(window_order(120)));
	assert_eq!(read::<f64>(w120, "carry_in"), Some(20.0));
}

#[test]
fn update_in_current_window_recomputes_carry() {
	// The carry is derived from the window value, so an update to the closing observation must
	// change what the next window carries in.
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let _ = h
		.apply(TestChangeBuilder::new()
			.update(input_row(1, "BTC", 0, 10.0), input_row(1, "BTC", 0, 50.0))
			.build())
		.expect("apply");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 60, 1.0)).build()).expect("apply");
	let r = (&layout, out.diffs[0].post().expect("post"), 0);
	assert_eq!(read::<u64>(r, "window_start"), Some(window_order(60)));
	assert_eq!(read::<f64>(r, "carry_in"), Some(50.0), "carry reflects the post-update close");
}

#[test]
fn late_event_accepted_while_drop_is_open() {
	// while the drop window has not elapsed, a late event must still reopen its earlier window
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 60, 20.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 0, 99.0)).build()).expect("apply");
	assert!(!out.diffs.is_empty(), "ungated carry driver accepts late events");
}

struct SealedCarry;

impl OperatorMetadata for SealedCarry {
	const NAME: &'static str = "immutable_carry";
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
		OperatorColumn {
			name: "has_carry",
			type_constraint: TypeConstraint::of(ValueType::Bool),
			description: "has_carry",
			dictionary_of: None,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl WindowedOperator for SealedCarry {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = EntryMapAccumulator<u64, f64>;
	type Output = CarryOut;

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
		ctx: &mut impl GuestContext<Windowed>,
		cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(String, (u64, f64))>>, SdkError> {
		TestCarry.extract(ctx, cols, rows)
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> EntryMapAccumulator<u64, f64> {
		EntryMapAccumulator::default()
	}
}

impl CarryEmit for SealedCarry {
	type Carry = f64;

	fn build_output(
		&self,
		group: &String,
		span: WindowSpan<ByDateTime>,
		value: &BTreeMap<u64, f64>,
		prev_carry: Option<&f64>,
	) -> Option<CarryOut> {
		TestCarry.build_output(group, span, value, prev_carry)
	}

	fn carry_forward(&self, value: &BTreeMap<u64, f64>, prev_carry: Option<&f64>) -> Option<f64> {
		TestCarry.carry_forward(value, prev_carry)
	}
}

#[test]
fn a_stopped_feed_still_drains_group_meta_on_the_seal_timer() {
	// Carry windows prune relative to the newest window a group has seen, so a group that
	// stops reporting stalls; only the flow watermark can drive its reclamation.
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<SealedCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	let _ = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 10.0))
			.insert(input_row(2, "ETH", 0, 50.0))
			.build())
		.expect("apply");
	let before = h.snapshot_state().len();

	let fired = h.advance_flow_watermark(DateTime::from_millis(10_000)).expect("advance flow watermark");

	assert!(fired > 0, "the insert must have armed a seal timer that the flow watermark then passes");
	assert!(
		h.snapshot_state().len() < before,
		"a fired seal timer must forget the meta of groups that stopped reporting, but the \
		 store went from {before} rows to {}",
		h.snapshot_state().len()
	);
}

#[test]
fn a_ladder_advancing_on_its_own_event_time_keeps_publishing_every_window() {
	// Production stall this pins: solana::market::{twap,vwap,volume,ohlcv}::* published rows for
	// the very first block of a replayed corpus and then never again. The corpus carries event
	// timestamps but the flow watermark advanced on arrival, so from the second batch on the first
	// admitted instant sat weeks ahead of every window and `seal` discarded each bucket before it emitted.
	//
	// The window coordinate and the first admitted instant must be read on the same clock. Here the
	// flow watermark advances exactly as the feed does - from the rows' own #time, which is what
	// `latest_row_time` feeds it in production - so a ladder that keeps receiving must keep
	// publishing, however many windows it has crossed.
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<SealedCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");

	let mut published = 0usize;
	for (rn, ts) in [(1u64, 0u64), (2, 60), (3, 120), (4, 180), (5, 240)] {
		let out = h
			.apply(TestChangeBuilder::new().insert(input_row(rn, "BTC", ts, 10.0 + ts as f64)).build())
			.expect("apply");
		assert!(
			!out.diffs.is_empty(),
			"the window at event_ts={ts} published nothing; a ladder whose flow watermark tracks its \
			 own feed must never seal the window it is currently filling"
		);
		published += 1;
		h.advance_flow_watermark(DateTime::from_millis(ts as i64)).expect("advance flow watermark");
	}

	assert_eq!(published, 5, "every window in the ladder must publish, not just the first");
}

#[test]
fn a_flow_watermark_genuinely_past_the_seal_envelope_does_seal_the_window() {
	// The mirror of the stall above, and the reason that one cannot simply be "never seal".
	// Sealing is what bounds operator state: once the flow watermark is truly past window + drop,
	// late mutations for that window have to be refused, or a stalled group's buckets accumulate
	// without limit. SealedCarry seals 120ms after a 60ms window, so a flow watermark at 10_000ms is
	// far outside the envelope of the window starting at 0.
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<SealedCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");

	let opened = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	assert!(!opened.diffs.is_empty(), "precondition: the window at 0 opened and published");

	h.advance_flow_watermark(DateTime::from_millis(10_000)).expect("advance flow watermark");

	let late = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 0, 99.0)).build()).expect("apply");
	assert!(
		late.diffs.is_empty(),
		"a row landing in a window the flow watermark has already sealed must be dropped, not merged; \
		 accepting it reopens a closed window and unbounds the operator's state"
	);
}

#[test]
fn a_late_insert_into_a_sealed_carry_window_is_counted_in_the_sample() {
	// A dropped row the sample does not count never reaches system metrics, so late input stays invisible.
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<SealedCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(10_000)).expect("advance flow watermark");
	assert_eq!(
		h.sample().expect("a windowed operator reports a sample").drops.rows_in_sealed_windows,
		Some(0),
		"a windowed operator must report the reason at zero before anything is dropped"
	);

	h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 0, 99.0)).build()).expect("apply");
	h.apply(TestChangeBuilder::new().insert(input_row(3, "BTC", 0, 98.0)).build()).expect("apply");

	assert_eq!(
		h.sample().expect("a windowed operator reports a sample").drops.rows_in_sealed_windows,
		Some(2),
		"the count must keep adding across applies, one per dropped row"
	);
}

#[test]
fn a_carry_time_window_arms_a_seal_timer() {
	// a driver with a required window must always arm a seal timer
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");

	assert!(!h.armed_timers().is_empty(), "a windowed operator must arm a seal timer on its first insert");
}

#[test]
fn create_without_a_window_reports_flow_065() {
	// require_window must refuse a missing window before any row reaches the aggregator
	let Err(err) = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new()
		.with(ApplyWith::default())
		.build()
	else {
		panic!("create must refuse a missing window");
	};
	assert!(err.to_string().contains("FLOW_065"), "expected FLOW_065, got: {err}");
}

#[test]
fn create_with_the_wrong_window_kind_reports_flow_066() {
	// require_window must refuse a window kind this driver does not support
	let with = ApplyWith {
		windows: Windows::Single(
			WindowKind::Rolling {
				size: WindowSize::Duration(millis(3)),
				lag: None,
				pane: None,
				on_empty: OnEmpty::Remove,
			},
			None,
		),
		drop: None,
		forget: None,
	};
	let Err(err) = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new().with(with).build() else {
		panic!("create must refuse an unsupported window kind");
	};
	assert!(err.to_string().contains("FLOW_066"), "expected FLOW_066, got: {err}");
}

#[test]
fn a_refilled_carry_window_publishes_an_insert() {
	// Downstream already dropped the removed row, so an update retracting it corrupts every consumer.
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().remove(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1, "precondition: the emptied window publishes its removal");
	assert_eq!(out.diffs[0].kind(), DiffType::Remove, "precondition");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 30, 5.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1, "a refilled window publishes once");
	assert_eq!(out.diffs[0].kind(), DiffType::Insert);
	assert_eq!(read::<f64>((&layout, out.diffs[0].post().expect("post"), 0), "sum"), Some(5.0));
}

#[test]
fn an_emptied_carry_window_publishes_nothing_when_folded() {
	// A second removal of a row downstream already dropped is a retraction of nothing.
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().remove(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	assert_eq!(out.diffs[0].kind(), DiffType::Remove, "precondition: the emptied window publishes its removal");
	h.advance_flow_watermark(DateTime::from_millis(10_000)).expect("advance flow watermark");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "ETH", 10_000, 1.0)).build()).expect("apply");
	assert!(out.diffs.iter().all(|d| d.kind() == DiffType::Insert), "only the new window publishes");
	assert_eq!(out.diffs.iter().map(|d| d.post().expect("post").len()).sum::<usize>(), 1);
}

#[test]
fn an_emptied_carry_window_carries_nothing_into_the_next_window() {
	// A carry taken from a withdrawn window seeds the next window with a close that no longer exists.
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<TestCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().remove(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	assert_eq!(out.diffs[0].kind(), DiffType::Remove, "precondition: the emptied window publishes its removal");

	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 70, 5.0)).build()).expect("apply");

	let r = (&layout, out.diffs[0].post().expect("post"), 0);
	assert_eq!(read::<u64>(r, "window_start"), Some(window_order(60)));
	assert_eq!(read::<bool>(r, "has_carry"), Some(false), "the only prior window was withdrawn");
	assert_eq!(read::<f64>(r, "carry_in"), Some(0.0));
}

#[test]
fn pairs_past_the_old_batch_size_are_all_sealed_across_seal_slice_fires() {
	// A seal fire must stop at its row budget and hand the rest to slice fires, otherwise one commit seals the
	// whole hour.
	let mut h = InProcessOperatorHarnessBuilder::<RowDriver<SealedCarry, Carry>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	for group in 0..300u64 {
		h.apply(TestChangeBuilder::new().insert(input_row(group + 1, &format!("G{group}"), 0, 1.0)).build())
			.expect("apply");
	}
	let seal_rows = |h: &mut InProcessOperatorHarness<RowDriver<SealedCarry, Carry>>| {
		h.operator_queue_len(KeyspaceId::OPERATOR_QUEUE_TUMBLING_SEAL)
	};
	assert_eq!(seal_rows(&mut h), 300, "precondition: one due row per pair");

	// The watermark must stop at the seal instant, otherwise the forget pass ticks count as seal fires.
	let seal = h
		.armed_timers()
		.into_iter()
		.find(|timer| timer.kind == TimerKind::Seal)
		.expect("the inserts arm a seal timer");

	let closes = h.cell_closes();
	let fired = h.advance_flow_watermark(seal.due).expect("advance flow watermark") - (h.cell_closes() - closes);

	assert_eq!(
		(fired, seal_rows(&mut h)),
		(38, 0),
		"300 due pairs must be sealed in slices of eight index rows with none left behind"
	);
}
