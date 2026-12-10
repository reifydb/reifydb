// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{layout::RowLayout, shape::RowShapeField};
use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowSize},
	interface::{catalog::flow::OperatorId, change::Change, flow::OperatorCapability},
	metrics::heap::HeapSize,
	operator_with::{ApplyWith, WithSpan},
	state::timer::TimerKind,
};
use reifydb_flow_async::{
	operator::state::seal::coord::Coord,
	window::{
		accumulator::{MergeAccumulator, WindowAccumulator},
		coord::ByDateTime,
		settings::WindowSettings,
	},
};
use reifydb_sdk::{
	flow::operator::{
		OperatorMetadata,
		column::operator::OperatorColumn,
		context::{GuestContext, Windowed},
		view::{ColumnsView, RowView},
		windowed::{
			operator::{AllKinds, Emit, NoRolling, WindowedOperator},
			plain::PlainDriver,
		},
	},
	row,
};
use reifydb_testing_chaos::operator::event::Row as CoreRow;
use reifydb_testing_sdk::{
	builders::{TestChangeBuilder, TestOperatorRowBuilder, operator_layout},
	in_process::harness::InProcessOperatorHarnessBuilder,
};
use reifydb_value::{
	config::ExtensionParams,
	factory::time::millis,
	value::{Value, constraint::TypeConstraint, datetime::DateTime, diff_type::DiffType, value_type::ValueType},
};

use crate::sdk::{output_layout, read};

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, Default, PartialEq, HeapSize)]
pub(crate) struct PaneSum {
	sum: f64,
	count: u64,
}

impl WindowAccumulator for PaneSum {
	type Contributions = Vec<f64>;
	type Output = f64;

	fn add(&mut self, contributions: &[f64]) {
		for contribution in contributions {
			self.sum += contribution;
			self.count += 1;
		}
	}

	fn remove(&mut self, contributions: &[f64]) {
		for contribution in contributions {
			self.sum -= contribution;
			self.count = self.count.saturating_sub(1);
		}
	}

	fn finalize(&self) -> Option<f64> {
		(self.count > 0).then_some(self.sum)
	}
}

impl MergeAccumulator for PaneSum {
	fn merge(&mut self, other: &Self) {
		self.sum += other.sum;
		self.count += other.count;
	}
}

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
pub(crate) struct SumOut {
	group: String,
	sum: f64,
	start: u64,
	end: u64,
}

row!(SumOut {
	group: String,
	sum: f64,
	start: u64,
	end: u64
});

macro_rules! sum_operator {
	($name:ident, $kinds:ty) => {
		pub(crate) struct $name;

		impl OperatorMetadata for $name {
			const NAME: &'static str = "sum";
			const VERSION: &'static str = "0.0.1";
			const DESCRIPTION: &'static str = "test fixture";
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
					name: "sum",
					type_constraint: TypeConstraint::unconstrained(ValueType::Float64),
					description: "sum",
					dictionary_of: None,
					optional: false,
				},
				OperatorColumn {
					name: "start",
					type_constraint: TypeConstraint::unconstrained(ValueType::Uint64),
					description: "start",
					dictionary_of: None,
					optional: false,
				},
				OperatorColumn {
					name: "end",
					type_constraint: TypeConstraint::unconstrained(ValueType::Uint64),
					description: "end",
					dictionary_of: None,
					optional: false,
				},
			];
			const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
		}

		impl WindowedOperator for $name {
			type Coord = ByDateTime;
			type GroupKey = String;
			type Accumulator = PaneSum;
			type Output = SumOut;

			fn create(_: OperatorId, _: &ExtensionParams, _: &ApplyWith) -> Result<Self, SdkError> {
				Ok(Self)
			}

			fn coord(
				&self,
				cols: &impl ColumnsView,
				rows: &[usize],
			) -> Result<Vec<Option<ByDateTime>>, SdkError> {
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
				_: &mut impl GuestContext<Windowed>,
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

			fn new_accumulator(&self, _: &WindowSettings<ByDateTime>) -> PaneSum {
				PaneSum::default()
			}
		}

		impl Emit for $name {
			type Kinds = $kinds;

			fn build_output(
				&self,
				group: &String,
				span: reifydb_flow_async::window::span::WindowSpan<ByDateTime>,
				value: &f64,
			) -> Option<SumOut> {
				Some(SumOut {
					group: group.clone(),
					sum: *value,
					start: span.start.to_order(),
					end: span.end.to_order(),
				})
			}
		}
	};
}

sum_operator!(SumAnyKind, AllKinds);
sum_operator!(SumTumblingOnly, NoRolling);

pub(crate) fn input_fields() -> Vec<RowShapeField> {
	vec![
		RowShapeField::unconstrained("group", ValueType::Utf8),
		RowShapeField::unconstrained("ts", ValueType::Uint64),
		RowShapeField::unconstrained("value", ValueType::Float64),
	]
}

pub(crate) fn input_row(rn: u64, group: &str, ts: u64, value: f64) -> CoreRow {
	TestOperatorRowBuilder::new(rn)
		.with_values(vec![Value::Utf8(group.into()), Value::Uint64(ts), Value::float64(value)])
		.with_fields(input_fields())
		.with_time(DateTime::from_millis(ts as i64))
		.build()
}

fn rolling(size: u64, pane: Option<u64>, drop_span: u64) -> ApplyWith {
	ApplyWith {
		window: Some(WindowKind::Rolling {
			size: WindowSize::Duration(millis(size)),
			lag: None,
			pane: pane.map(millis),
			on_empty: OnEmpty::Remove,
		}),
		drop: Some(WithSpan::Duration(millis(drop_span))),
		immutable: None,
		forget: None,
	}
}

fn tumbling(size: u64) -> ApplyWith {
	ApplyWith {
		window: Some(WindowKind::Tumbling {
			size: WindowSize::Duration(millis(size)),
		}),
		drop: Some(WithSpan::Duration(millis(3_600_000))),
		immutable: None,
		forget: None,
	}
}

type Emitted = Vec<(DiffType, f64, u64, u64)>;

pub(crate) fn render(layout: &RowLayout, out: &Change) -> Emitted {
	let mut rendered = Vec::new();
	for diff in &out.diffs {
		let rows = match diff.kind() {
			DiffType::Remove => diff.pre().expect("pre"),
			_ => diff.post().expect("post"),
		};
		for i in 0..rows.len() {
			let r = (layout, rows, i);
			rendered.push((
				diff.kind(),
				read::<f64>(r, "sum").expect("sum"),
				read::<u64>(r, "start").expect("start"),
				read::<u64>(r, "end").expect("end"),
			));
		}
	}
	rendered
}

macro_rules! harness {
	($driver:ty, $with:expr) => {
		InProcessOperatorHarnessBuilder::<PlainDriver<$driver>>::new()
			.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
			.with($with)
			.build()
	};
}

pub(crate) use harness;
use reifydb_sdk::error::SdkError;

fn sums_after(size: u64, pane: u64, feed: &[(u64, f64)]) -> Vec<f64> {
	let mut h = harness!(SumAnyKind, rolling(size, Some(pane), 3_600_000)).expect("harness");
	let mut sums = Vec::new();
	for (i, (ts, value)) in feed.iter().enumerate() {
		let out = h
			.apply(TestChangeBuilder::new().insert(input_row(i as u64 + 1, "BTC", *ts, *value)).build())
			.expect("apply");
		sums.extend(render(&output_layout(&h), &out).into_iter().map(|(_, sum, _, _)| sum));
	}
	sums
}

#[test]
fn a_rolling_view_emits_the_merged_sum_of_its_panes_as_one_row_per_group() {
	// Each pane is a separate accumulator, so the emitted sum only grows if the engine merges them all.
	let mut h = harness!(SumAnyKind, rolling(3, Some(1), 3_600_000)).expect("harness");
	let mut trace = Vec::new();
	for (i, (ts, value)) in [(0u64, 1.0), (1, 2.0), (2, 4.0)].into_iter().enumerate() {
		let out = h
			.apply(TestChangeBuilder::new().insert(input_row(i as u64 + 1, "BTC", ts, value)).build())
			.expect("apply");
		trace.extend(render(&output_layout(&h), &out).into_iter().map(|(kind, sum, _, _)| (kind, sum)));
	}

	assert_eq!(trace, vec![(DiffType::Insert, 1.0), (DiffType::Update, 3.0), (DiffType::Update, 7.0)]);
}

#[test]
fn a_rolling_window_evicts_panes_beyond_the_size_over_the_pane() {
	// Capacity is size over pane; if it were ignored or off by one, the oldest pane would stay in the sum.
	let feed = [(0, 1.0), (1, 2.0), (2, 4.0), (3, 8.0)];

	let three_panes = sums_after(3, 1, &feed);
	let two_panes = sums_after(2, 1, &feed);

	assert_eq!(three_panes, vec![1.0, 3.0, 7.0, 14.0], "3ms over 1ms panes keeps the newest three");
	assert_eq!(two_panes, vec![1.0, 3.0, 6.0, 12.0], "2ms over 1ms panes keeps the newest two");
}

#[test]
fn rows_inside_one_pane_share_it_and_do_not_count_toward_capacity() {
	// Bucketing is by the pane width; treating each row as its own pane would evict live rows early.
	let sums = sums_after(30, 10, &[(3, 1.0), (7, 2.0), (12, 4.0), (25, 8.0)]);

	assert_eq!(sums, vec![1.0, 3.0, 7.0, 15.0], "all four rows fall in three panes, within capacity 3");
}

#[test]
fn the_rolling_span_ends_at_the_newest_pane_and_reaches_back_one_size() {
	// The engine gives the guest a span; it must end where the newest pane ends, not at the row time.
	let mut h = harness!(SumAnyKind, rolling(30, Some(10), 3_600_000)).expect("harness");

	let out = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 1_003, 1.0)).build()).expect("apply");

	let start = DateTime::from_millis(980).to_order();
	let end = DateTime::from_millis(1_010).to_order();
	assert_eq!(render(&output_layout(&h), &out), vec![(DiffType::Insert, 1.0, start, end)]);
}

#[test]
fn an_emptied_rolling_window_withdraws_its_row() {
	// A group whose panes all empty must retract its row; otherwise a stale total stays visible.
	let mut h = harness!(SumAnyKind, rolling(3, Some(1), 3_600_000)).expect("harness");
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 5.0)).build()).expect("apply");

	let out = h.apply(TestChangeBuilder::new().remove(input_row(1, "BTC", 0, 5.0)).build()).expect("apply");

	let kinds: Vec<DiffType> = render(&output_layout(&h), &out).into_iter().map(|(kind, ..)| kind).collect();
	assert_eq!(kinds, vec![DiffType::Remove]);
}

#[test]
fn a_row_pushing_a_sealed_row_out_of_a_full_ring_reaches_its_live_pane() {
	// the removed pane is already past the window, so the insert must still land, otherwise the live row is lost.
	let mut h = harness!(SumAnyKind, rolling(5_000, Some(1), 500)).expect("harness");
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 1_000, 5.0)).build()).expect("apply");
	h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 2_000, 10.0)).build()).expect("apply");

	let out = h
		.apply(TestChangeBuilder::new()
			.remove(input_row(1, "BTC", 1_000, 5.0))
			.insert(input_row(1, "BTC", 8_000, 7.0))
			.build())
		.expect("apply");

	let last = render(&output_layout(&h), &out).last().map(|(kind, sum, ..)| (*kind, *sum));
	assert_eq!(last, Some((DiffType::Update, 7.0)), "emitted: {:?}", render(&output_layout(&h), &out));
}

#[test]
fn groups_roll_independently() {
	// The row key is the group alone; a shared key would merge two groups into one row.
	let mut h = harness!(SumAnyKind, rolling(3, Some(1), 3_600_000)).expect("harness");

	let out = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 1.0))
			.insert(input_row(2, "ETH", 0, 100.0))
			.build())
		.expect("apply");

	let mut sums: Vec<f64> = render(&output_layout(&h), &out).into_iter().map(|(_, sum, _, _)| sum).collect();
	sums.sort_by(f64::total_cmp);
	assert_eq!(sums, vec![1.0, 100.0]);
}

#[test]
fn a_row_older_than_the_seal_line_is_dropped_and_a_recent_one_is_kept() {
	// Sealing is by pane time; if it never fired, late rows would silently reopen closed panes.
	let mut h = harness!(SumAnyKind, rolling(3, Some(1), 10)).expect("harness");
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 100, 1.0)).build()).expect("apply");
	let kept = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 99, 2.0)).build()).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(110)).expect("flow watermark");

	let dropped = h.apply(TestChangeBuilder::new().insert(input_row(3, "BTC", 50, 4.0)).build()).expect("apply");

	assert!(!render(&output_layout(&h), &kept).is_empty(), "a row inside the drop window is still admitted");
	assert!(render(&output_layout(&h), &dropped).is_empty(), "a row below the seal line must be dropped");
}

#[test]
fn the_same_operator_runs_tumbling_when_the_view_says_tumbling() {
	// One driver serves both kinds; a tumbling view must not be routed into the rolling engine.
	let mut h = harness!(SumAnyKind, tumbling(10)).expect("harness");

	let out = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 13, 1.0)).build()).expect("apply");

	let start = DateTime::from_millis(10).to_order();
	let end = DateTime::from_millis(20).to_order();
	assert_eq!(render(&output_layout(&h), &out), vec![(DiffType::Insert, 1.0, start, end)]);
}

#[test]
fn a_rolling_view_without_a_pane_reports_flow_075() {
	// Without a pane the engine cannot bucket rows or size the buffer; it must fail at create, not run blind.
	let err = harness!(SumAnyKind, rolling(3, None, 3_600_000)).err().expect("create must fail");

	assert!(err.to_string().contains("FLOW_075"), "expected FLOW_075, got: {err}");
}

#[test]
fn a_rolling_view_on_a_no_rolling_operator_reports_flow_066() {
	// A NoRolling operator has no valid pane merge; running it as rolling would emit wrong values.
	let err = harness!(SumTumblingOnly, rolling(3, Some(1), 3_600_000)).err().expect("create must fail");

	assert!(err.to_string().contains("FLOW_066"), "expected FLOW_066, got: {err}");
}

#[test]
fn a_stopped_rolling_group_gives_back_its_meta_once_the_flow_watermark_passes_it() {
	// The seal may add only its ledger row; a rolling driver that never ages out leaves every dead group's meta.
	let mut h = harness!(SumAnyKind, rolling(3, Some(1), 10)).expect("harness");
	for i in 0..6u64 {
		h.apply(TestChangeBuilder::new().insert(input_row(i + 1, "BTC", 100 + i, 1.0)).build()).expect("apply");
	}
	let before = h.snapshot_state().len();

	h.advance_flow_watermark(DateTime::from_millis(10_000_000)).expect("flow watermark");

	assert!(h.snapshot_state().len() <= before, "the seal must forget the dead group's meta, not add to state");
}

#[test]
fn a_withdrawn_rolling_group_leaves_only_its_meta_behind() {
	// Each withdrawn group may keep its group row and age out entry for the seal to forget; a leaked row number
	// mapping adds a third.
	let state_after = |groups: u64| {
		let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SumAnyKind>>::new()
			.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
			.with(rolling(3, Some(1), 3_600_000))
			.build()
			.expect("harness");
		for i in 0..groups {
			let group = format!("G{i}");
			h.apply(TestChangeBuilder::new().insert(input_row(i + 1, &group, 0, 5.0)).build())
				.expect("apply");
			h.apply(TestChangeBuilder::new().remove(input_row(i + 1, &group, 0, 5.0)).build())
				.expect("apply");
		}
		h.snapshot_state().len()
	};

	assert!(state_after(20) <= state_after(5) + 30, "state must grow by at most two rows per withdrawn group");
}

#[test]
fn a_rolling_group_arms_its_decay_timer_one_size_past_its_oldest_pane() {
	// A timer earlier than oldest + size frees a pane still in the window; a later one keeps a dead pane in the
	// output.
	let mut h = harness!(SumAnyKind, rolling(3, Some(1), 10)).expect("harness");

	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 100, 5.0)).build()).expect("apply");

	let decay: Vec<(DateTime, TimerKind)> =
		h.armed_timers().into_iter().filter(|t| t.key == b"rolling-decay").map(|t| (t.due, t.kind)).collect();
	assert_eq!(decay, vec![(DateTime::from_millis(103), TimerKind::Seal)]);
}

#[test]
fn a_dead_rolling_group_is_removed_on_its_timer_with_its_last_value() {
	// Without a Remove on the timer, a quiet group's last total stays visible forever.
	let mut h = harness!(SumAnyKind, rolling(3, Some(1), 10)).expect("harness");
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 100, 5.0)).build()).expect("apply");

	let out = h
		.on_timer(DateTime::from_millis(117), TimerKind::Seal, b"rolling-dead")
		.expect("timer")
		.expect("the dead group must emit");

	let start = DateTime::from_millis(98).to_order();
	let end = DateTime::from_millis(101).to_order();
	assert_eq!(render(&output_layout(&h), &out), vec![(DiffType::Remove, 5.0, start, end)]);
}

#[test]
fn a_group_revived_inside_its_window_keeps_its_old_panes() {
	// A pane still above clock - size must survive a quiet spell; one below it is gone and takes no late row.
	let mut h = harness!(SumAnyKind, rolling(3, Some(1), 10)).expect("harness");
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 100, 1.0)).build()).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(102)).expect("flow watermark");

	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 102, 2.0)).build()).expect("apply");

	let trace: Vec<(DiffType, f64)> =
		render(&output_layout(&h), &out).into_iter().map(|(kind, sum, _, _)| (kind, sum)).collect();
	assert_eq!(trace, vec![(DiffType::Update, 3.0)]);

	h.advance_flow_watermark(DateTime::from_millis(110)).expect("flow watermark");
	let late = h.apply(TestChangeBuilder::new().insert(input_row(3, "BTC", 104, 4.0)).build()).expect("apply");
	assert!(
		render(&output_layout(&h), &late).is_empty(),
		"a row into a pane at or below clock - size must be dropped"
	);
}

#[test]
fn a_quiet_stream_frees_every_dead_group() {
	// Each dead timer must re-arm for the next group, otherwise a quiet stream strands all but the first.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SumAnyKind>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(rolling(3, Some(1), 10))
		.build()
		.expect("harness");
	h.apply(TestChangeBuilder::new()
		.insert(input_row(1, "A", 100, 1.0))
		.insert(input_row(2, "B", 110, 2.0))
		.build())
		.expect("apply");
	let applied = h.history_len();

	h.advance_flow_watermark(DateTime::from_millis(106)).expect("flow watermark");
	let decay: Vec<(DateTime, TimerKind)> =
		h.armed_timers().into_iter().filter(|t| t.key == b"rolling-decay").map(|t| (t.due, t.kind)).collect();
	assert_eq!(
		decay,
		vec![(DateTime::from_millis(113), TimerKind::Seal)],
		"the timer must re-arm on B after A dies"
	);

	h.advance_flow_watermark(DateTime::from_millis(115)).expect("flow watermark");
	assert!(
		!h.armed_timers().iter().any(|t| t.key == b"rolling-decay"),
		"B's own decay timer must free it and leave nothing armed"
	);

	let freed: Vec<(DiffType, f64)> = (applied..h.history_len())
		.flat_map(|index| render(&output_layout(&h), &h[index]))
		.map(|(kind, sum, _, _)| (kind, sum))
		.collect();
	assert_eq!(freed, vec![(DiffType::Remove, 1.0), (DiffType::Remove, 2.0)]);
	let out = h.apply(TestChangeBuilder::new().insert(input_row(3, "C", 200, 7.0)).build()).expect("apply");
	let trace: Vec<(DiffType, f64)> =
		render(&output_layout(&h), &out).into_iter().map(|(kind, sum, _, _)| (kind, sum)).collect();
	assert_eq!(trace, vec![(DiffType::Insert, 7.0)]);
}

#[test]
fn a_rolling_update_carries_the_last_emitted_value_as_its_pre() {
	// A downstream sum subtracts pre and adds post, so a pre that is not the last emitted value leaves a stale
	// total.
	let mut h = harness!(SumAnyKind, rolling(3, Some(1), 3_600_000)).expect("harness");
	let layout = output_layout(&h);
	let mut updates = Vec::new();
	for (i, (ts, value)) in [(0u64, 1.0), (1, 2.0), (2, 4.0)].into_iter().enumerate() {
		let out = h
			.apply(TestChangeBuilder::new().insert(input_row(i as u64 + 1, "BTC", ts, value)).build())
			.expect("apply");
		for diff in out.diffs.iter().filter(|diff| diff.kind() == DiffType::Update) {
			let pre = read::<f64>((&layout, diff.pre().expect("update pre"), 0), "sum").expect("pre sum");
			let post =
				read::<f64>((&layout, diff.post().expect("update post"), 0), "sum").expect("post sum");
			updates.push((pre, post));
		}
	}

	assert_eq!(updates, vec![(1.0, 3.0), (3.0, 7.0)], "each pre must be the sum emitted just before it");
}

#[test]
fn dead_groups_past_one_batch_at_one_instant_are_all_freed_by_the_decay_timer_alone() {
	// A fired decay timer must arm again while dead groups are left, otherwise a batch cap strands the rest.
	let freed_by_timers = |groups: u64| {
		let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SumAnyKind>>::new()
			.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
			.with(rolling(3, Some(1), 10))
			.build()
			.expect("harness");
		for group in 0..groups {
			h.apply(TestChangeBuilder::new()
				.insert(input_row(group + 1, &format!("G{group}"), 100, 1.0))
				.build())
				.expect("apply");
		}
		let applied = h.history_len();
		h.advance_flow_watermark(DateTime::from_millis(1_000)).expect("flow watermark");
		let removed = (applied..h.history_len())
			.flat_map(|index| render(&output_layout(&h), &h[index]))
			.filter(|(kind, _, _, _)| *kind == DiffType::Remove)
			.count() as u64;
		let armed = h.armed_timers().iter().filter(|t| t.key == b"rolling-decay").count();
		(removed, armed)
	};

	assert_eq!(freed_by_timers(200), (200, 0), "precondition: dead groups within one batch must all be freed");
	assert_eq!(freed_by_timers(300), (300, 0), "dead groups past one batch must all be freed with no timer left");
}

#[test]
fn dead_groups_past_the_old_batch_size_are_all_freed_by_one_decay_fire() {
	// One fire must free every dead group, otherwise each extra round re-reads the backlog it already freed.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SumAnyKind>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(rolling(3, Some(1), 10))
		.build()
		.expect("harness");
	for group in 0..300u64 {
		h.apply(TestChangeBuilder::new().insert(input_row(group + 1, &format!("G{group}"), 100, 1.0)).build())
			.expect("apply");
	}
	let applied = h.history_len();

	let fired = h.advance_flow_watermark(DateTime::from_millis(1_000)).expect("flow watermark");

	let removed = (applied..h.history_len())
		.flat_map(|index| render(&output_layout(&h), &h[index]))
		.filter(|(kind, _, _, _)| *kind == DiffType::Remove)
		.count();
	assert_eq!((fired, removed), (1, 300), "300 dead groups must be freed by a single fired timer");
}
