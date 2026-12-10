// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::RowShapeField;
use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowRequirements, WindowSize, WindowSizeDomain},
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	metrics::heap::HeapSize,
	operator_with::{ApplyWith, WithSpan},
};
use reifydb_flow_async::window::{
	accumulator::{MergeAccumulator, WindowAccumulator, invertible::moments::Moments},
	coord::ByDateTime,
	settings::WindowSettings,
	span::WindowSpan,
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		MountedOperator, OperatorMetadata,
		column::operator::OperatorColumn,
		context::{GuestContext, Windowed},
		view::{ColumnsView, RowView},
		windowed::{
			operator::{AllKinds, Emit, WindowedOperator},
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
	value::{
		Value, constraint::TypeConstraint, datetime::DateTime, diff_type::DiffType,
		system_columns::SystemColumn, value_type::ValueType,
	},
};

use crate::sdk::{output_layout, read};

// Rolling sum where each window is itself an invertible accumulator, so rows can share a
// window coordinate and a single event can be removed without dropping the whole window.

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, Default, HeapSize)]
struct WindowSum {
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
struct TestOut {
	group: String,
	rolling_sum: f64,
	windows: u32,
}

row!(TestOut {
	group: String,
	rolling_sum: f64,
	windows: u32
});

struct TestRollingSum;

impl OperatorMetadata for TestRollingSum {
	const NAME: &'static str = "test_rolling_sum";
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

impl WindowedOperator for TestRollingSum {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = WindowSum;
	type Output = TestOut;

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

impl Emit for TestRollingSum {
	type Kinds = AllKinds;

	fn build_output(&self, group: &String, _span: WindowSpan<ByDateTime>, value: &(f64, u32)) -> Option<TestOut> {
		Some(TestOut {
			group: group.clone(),
			rolling_sum: value.0,
			windows: value.1,
		})
	}
}

fn input_fields() -> Vec<RowShapeField> {
	vec![
		RowShapeField::unconstrained("group", ValueType::Utf8),
		RowShapeField::unconstrained("window_start", ValueType::Uint64),
		RowShapeField::unconstrained("value", ValueType::Float64),
	]
}

fn input_row(rn: u64, group: &str, window_start: u64, value: f64) -> CoreRow {
	// #time is stamped from the same coordinate the fixture buckets on, so these tests assert
	// the same thing before and after the window coordinate moves onto #time. Leaving it
	// unstamped would park every row at the epoch and collapse all windows into one bucket.
	TestOperatorRowBuilder::new(rn)
		.with_values(vec![Value::Utf8(group.into()), Value::Uint64(window_start), Value::float64(value)])
		.with_fields(input_fields())
		.with_time(DateTime::from_millis(window_start as i64))
		.build()
}

fn window_with() -> ApplyWith {
	ApplyWith {
		window: Some(WindowKind::Rolling {
			size: WindowSize::Duration(millis(3)),
			lag: None,
			pane: Some(millis(1)),
			on_empty: OnEmpty::Remove,
		}),
		drop: Some(WithSpan::Duration(millis(3_600_000))),
		immutable: None,
		forget: None,
	}
}

fn sealed_with() -> ApplyWith {
	ApplyWith {
		window: Some(WindowKind::Rolling {
			size: WindowSize::Duration(millis(3)),
			lag: None,
			pane: Some(millis(1)),
			on_empty: OnEmpty::Remove,
		}),
		drop: Some(WithSpan::Duration(millis(117))),
		immutable: None,
		forget: None,
	}
}

#[test]
fn single_insert_emits_insert() {
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestRollingSum>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let out = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	assert_eq!(out.diffs.len(), 1);
	let diff = &out.diffs[0];
	assert_eq!(diff.kind(), DiffType::Insert);
	let r = (&layout, diff.post().expect("post"), 0);
	assert_eq!(read::<f64>(r, "rolling_sum"), Some(10.0));
	assert_eq!(read::<u32>(r, "windows"), Some(1));
}

#[test]
fn multiple_events_accumulate_within_one_window() {
	// Two rows sharing a window coordinate must accumulate, not overwrite each other.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestRollingSum>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let out = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 3.0))
			.insert(input_row(2, "BTC", 0, 4.0))
			.build())
		.expect("apply");
	let r = (&layout, out.diffs[0].post().expect("post"), 0);
	assert_eq!(read::<f64>(r, "rolling_sum"), Some(7.0));
	assert_eq!(read::<u32>(r, "windows"), Some(1), "both rows landed in the same window");
}

#[test]
fn partial_remove_within_window_keeps_window_alive() {
	// Removing one of two events inside a window must leave the window standing, not drop it.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestRollingSum>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 3.0))
			.insert(input_row(2, "BTC", 0, 4.0))
			.build())
		.expect("apply");
	let out = h.apply(TestChangeBuilder::new().remove(input_row(1, "BTC", 0, 3.0)).build()).expect("apply");
	let r = (&layout, out.diffs[0].post().expect("post"), 0);
	assert_eq!(read::<f64>(r, "rolling_sum"), Some(4.0));
	assert_eq!(read::<u32>(r, "windows"), Some(1), "window survives partial removal");
}

#[test]
fn update_within_window_applies_post_minus_pre() {
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestRollingSum>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let out = h
		.apply(TestChangeBuilder::new()
			.update(input_row(1, "BTC", 0, 10.0), input_row(1, "BTC", 0, 25.0))
			.build())
		.expect("apply");
	let r = (&layout, out.diffs[0].post().expect("post"), 0);
	assert_eq!(read::<f64>(r, "rolling_sum"), Some(25.0), "25, not 10 + 25");
}

#[test]
fn buffer_fills_then_evicts_oldest_window() {
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestRollingSum>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let out = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 1.0))
			.insert(input_row(2, "BTC", 1, 2.0))
			.insert(input_row(3, "BTC", 2, 3.0))
			.insert(input_row(4, "BTC", 3, 4.0))
			.build())
		.expect("apply");
	let r = (&layout, out.diffs[0].post().expect("post"), 0);
	assert_eq!(read::<f64>(r, "rolling_sum"), Some(9.0), "window 0 evicted: 2+3+4");
	assert_eq!(read::<u32>(r, "windows"), Some(3));
}

#[test]
fn late_window_event_accepted_while_drop_is_open() {
	// while the drop window has not elapsed, a late event must still merge into its older coordinate
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestRollingSum>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 60, 5.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 58, 99.0)).build()).expect("apply");
	assert!(!out.diffs.is_empty(), "a late event inside the window and the drop must be accepted");
}

#[test]
fn remove_clears_buffer_emits_remove() {
	// Emptying the buffer has to withdraw the previously emitted row; leaking a ghost row is
	// what breaks reorg retraction.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestRollingSum>>::new()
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
	assert_eq!(read::<f64>(r, "rolling_sum"), Some(10.0));
}

#[test]
fn multiple_groups_isolate_buffers() {
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestRollingSum>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let out = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 10.0))
			.insert(input_row(2, "ETH", 0, 50.0))
			.build())
		.expect("apply");
	assert_eq!(out.diffs.len(), 1);
	let post = out.diffs[0].post().expect("post");
	assert_eq!(post.len(), 2);
	assert_eq!(read::<String>((&layout, post, 0), "group").as_deref(), Some("BTC"));
	assert_eq!(read::<f64>((&layout, post, 0), "rolling_sum"), Some(10.0));
	assert_eq!(read::<String>((&layout, post, 1), "group").as_deref(), Some("ETH"));
	assert_eq!(read::<f64>((&layout, post, 1), "rolling_sum"), Some(50.0));
}

struct SealedRollingSum;

impl OperatorMetadata for SealedRollingSum {
	const NAME: &'static str = "sealed_rolling_sum";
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

impl WindowedOperator for SealedRollingSum {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = WindowSum;
	type Output = TestOut;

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
		ctx: &mut impl GuestContext<Windowed>,
		cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(String, f64)>>, SdkError> {
		TestRollingSum.extract(ctx, cols, rows)
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> WindowSum {
		WindowSum::default()
	}
}

impl Emit for SealedRollingSum {
	type Kinds = AllKinds;

	fn build_output(&self, group: &String, span: WindowSpan<ByDateTime>, value: &(f64, u32)) -> Option<TestOut> {
		TestRollingSum.build_output(group, span, value)
	}
}

#[test]
fn a_stopped_feed_still_drains_group_meta_on_the_seal_timer() {
	// A group that stops reporting must still be forgotten, or a high-cardinality group key
	// grows without bound; nothing moves here after the initial batch except the flow watermark.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<SealedRollingSum>>::new()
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
fn a_rolling_time_window_arms_a_seal_timer() {
	// a driver with a required window must always arm a seal timer
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<TestRollingSum>>::new()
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
	let Err(err) = InProcessOperatorHarnessBuilder::<PlainDriver<TestRollingSum>>::new()
		.with(ApplyWith::default())
		.build()
	else {
		panic!("create must refuse a missing window");
	};
	assert!(err.to_string().contains("FLOW_065"), "expected FLOW_065, got: {err}");
}

#[test]
fn a_plain_operator_with_all_kinds_publishes_tumbling_sliding_session_and_rolling() {
	// an AllKinds operator that hid sliding or rolling would have those views refused at create
	// a rolling kind must declare its pane, otherwise create builds a view the constructor then refuses
	assert_eq!(
		<PlainDriver<TestRollingSum> as MountedOperator>::WINDOW,
		WindowRequirements {
			takes_window: true,
			kinds: &["tumbling", "sliding", "session", "rolling"],
			domain: WindowSizeDomain::Time,
			needs_pane: true,
		}
	);
}

struct CarriedRollingSum;

impl OperatorMetadata for CarriedRollingSum {
	const NAME: &'static str = "carried_rolling_sum";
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

impl WindowedOperator for CarriedRollingSum {
	type Coord = ByDateTime;
	type GroupKey = String;
	type Accumulator = WindowSum;
	type Output = TestOut;

	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(Self)
	}

	fn coord(&self, cols: &impl ColumnsView, rows: &[usize]) -> Result<Vec<Option<ByDateTime>>, SdkError> {
		TestRollingSum.coord(cols, rows)
	}

	fn extract(
		&self,
		ctx: &mut impl GuestContext<Windowed>,
		cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(String, f64)>>, SdkError> {
		TestRollingSum.extract(ctx, cols, rows)
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> WindowSum {
		WindowSum::default()
	}
}

impl Emit for CarriedRollingSum {
	type Kinds = AllKinds;

	const CARRIES_EMPTY: bool = true;

	fn carry_empty(&self, prior: &TestOut) -> Option<TestOut> {
		(prior.windows != 0).then(|| TestOut {
			windows: 0,
			..prior.clone()
		})
	}

	fn build_output(&self, group: &String, span: WindowSpan<ByDateTime>, value: &(f64, u32)) -> Option<TestOut> {
		TestRollingSum.build_output(group, span, value)
	}
}

fn carried_with() -> ApplyWith {
	ApplyWith {
		window: Some(WindowKind::Rolling {
			size: WindowSize::Duration(millis(3)),
			lag: None,
			pane: Some(millis(1)),
			on_empty: OnEmpty::Carry,
		}),
		drop: Some(WithSpan::Duration(millis(3_600_000))),
		immutable: None,
		forget: None,
	}
}

#[test]
fn an_emptied_carried_window_updates_to_the_carried_row_and_the_next_event_updates_it() {
	// a remove here would drop a quiet pool from the view and the next event would insert it under a new number.
	let mut h = InProcessOperatorHarnessBuilder::<PlainDriver<CarriedRollingSum>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(carried_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let first = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	let number = read::<u64>((&layout, first.diffs[0].post().expect("post"), 0), SystemColumn::RowNumbers.name())
		.expect("row number");

	let emptied = h.apply(TestChangeBuilder::new().remove(input_row(1, "BTC", 0, 10.0)).build()).expect("apply");
	assert_eq!(emptied.diffs.len(), 1);
	assert_eq!(emptied.diffs[0].kind(), DiffType::Update, "an emptied carried window must update, never remove");
	let carried = emptied.diffs[0].post().expect("post");
	assert_eq!(
		read::<u64>((&layout, carried, 0), SystemColumn::RowNumbers.name()).expect("row number"),
		number,
		"the carried row must keep its row number"
	);
	assert_eq!(read::<u32>((&layout, carried, 0), "windows"), Some(0));
	assert_eq!(
		read::<f64>((&layout, carried, 0), "rolling_sum"),
		Some(10.0),
		"the carried row keeps the last level"
	);

	let next = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 1, 4.0)).build()).expect("apply");
	assert_eq!(next.diffs.len(), 1);
	assert_eq!(next.diffs[0].kind(), DiffType::Update, "the next event must update the carried row, never insert");
	assert_eq!(
		read::<u64>((&layout, next.diffs[0].post().expect("post"), 0), SystemColumn::RowNumbers.name())
			.expect("row number"),
		number
	);
	assert_eq!(read::<f64>((&layout, next.diffs[0].post().expect("post"), 0), "rolling_sum"), Some(4.0));
}

#[test]
fn a_carry_on_an_operator_without_a_carried_row_is_refused_with_flow_096() {
	// an operator that cannot carry would fall back to removing rows the view author asked to keep.
	let Err(err) =
		InProcessOperatorHarnessBuilder::<PlainDriver<TestRollingSum>>::new().with(carried_with()).build()
	else {
		panic!("create must refuse a carry the operator cannot honour");
	};
	assert!(err.to_string().contains("FLOW_096"), "expected FLOW_096, got: {err}");
}
