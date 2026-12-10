// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, collections::BTreeMap};

use reifydb_codec::row::shape::RowShapeField;
use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowRequirements, WindowSize, WindowSizeDomain},
	interface::{catalog::flow::OperatorId, flow::OperatorCapability},
	key::operator::state::{KeyspaceId, OperatorStateKey},
	metrics::heap::HeapSize,
	operator_with::{ApplyWith, WithSpan},
	state::timer::TimerKind,
};
use reifydb_flow_async::window::{
	accumulator::invertible::{keyed::KeyedInvertibleAccumulator, moments::Moments},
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
			top_k::TopKDriver,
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

// Rolling top-2 traders by summed volume. Each window cell is keyed and invertible so an
// Update or Remove subtracts a trade's volume rather than dropping the whole window.

#[reifydb_macro::operator_state]
#[derive(Clone, Debug, PartialEq, HeapSize)]
struct TopOut {
	group: String,
	rank: u32,
	trader: u64,
	volume: f64,
}

row!(TopOut {
	group: String,
	rank: u32,
	trader: u64,
	volume: f64
});

struct TestTopVolume;

impl OperatorMetadata for TestTopVolume {
	const NAME: &'static str = "test_top_volume";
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

impl WindowedOperator for TestTopVolume {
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

impl Emit for TestTopVolume {
	type Kinds = AllKinds;

	fn build_output(
		&self,
		group: &String,
		_span: WindowSpan<ByDateTime>,
		value: &BTreeMap<u64, Moments>,
	) -> Option<BTreeMap<u32, TopOut>> {
		let mut ranked: Vec<(u64, f64)> =
			value.iter().map(|(trader, moments)| (*trader, moments.sum())).collect();
		ranked.sort_by(|a, b| b.1.partial_cmp(&a.1).unwrap_or(Ordering::Equal).then_with(|| a.0.cmp(&b.0)));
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

fn input_fields() -> Vec<RowShapeField> {
	vec![
		RowShapeField::unconstrained("group", ValueType::Utf8),
		RowShapeField::unconstrained("window_start", ValueType::Uint64),
		RowShapeField::unconstrained("trader", ValueType::Uint64),
		RowShapeField::unconstrained("volume", ValueType::Float64),
	]
}

fn input_row(rn: u64, group: &str, window_start: u64, trader: u64, volume: f64) -> CoreRow {
	// #time is stamped from the same coordinate the fixture buckets on, so these tests assert
	// the same thing before and after the window coordinate moves onto #time. Leaving it
	// unstamped would park every row at the epoch and collapse all windows into one bucket.
	TestOperatorRowBuilder::new(rn)
		.with_values(vec![
			Value::Utf8(group.into()),
			Value::Uint64(window_start),
			Value::Uint64(trader),
			Value::float64(volume),
		])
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

fn dead_with() -> ApplyWith {
	ApplyWith {
		window: Some(WindowKind::Rolling {
			size: WindowSize::Duration(millis(3)),
			lag: None,
			pane: Some(millis(1)),
			on_empty: OnEmpty::Remove,
		}),
		drop: Some(WithSpan::Duration(millis(10))),
		immutable: None,
		forget: None,
	}
}

#[test]
fn same_window_volume_accumulates_per_trader() {
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	// Two trades for the same trader in one window must sum, not overwrite each other.
	let out = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 100, 5.0))
			.insert(input_row(2, "BTC", 0, 200, 9.0))
			.insert(input_row(3, "BTC", 0, 100, 3.0))
			.build())
		.expect("apply");
	let post = out.diffs[0].post().expect("post");
	let by_rank: BTreeMap<u32, (u64, f64)> = (0..post.len())
		.map(|i| {
			let r = (&layout, post, i);
			(
				read::<u32>(r, "rank").unwrap(),
				(read::<u64>(r, "trader").unwrap(), read::<f64>(r, "volume").unwrap()),
			)
		})
		.collect();
	assert_eq!(by_rank.get(&1).copied(), Some((200u64, 9.0)), "trader 200 leads at 9.0");
	assert_eq!(by_rank.get(&2).copied(), Some((100u64, 8.0)), "trader 100 volume summed 5+3 = 8.0");
}

#[test]
fn update_subtracts_old_volume_no_double_count() {
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let _ = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 100, 5.0))
			.insert(input_row(2, "BTC", 0, 200, 9.0))
			.build())
		.expect("apply");
	// The update must route remove(5)+add(20), so trader 100 lands on 20 and not 25.
	let out = h
		.apply(TestChangeBuilder::new()
			.update(input_row(1, "BTC", 0, 100, 5.0), input_row(1, "BTC", 0, 100, 20.0))
			.build())
		.expect("apply");
	let kinds: Vec<DiffType> = out.diffs.iter().map(|d| d.kind()).collect();
	assert!(kinds.contains(&DiffType::Update), "ranks changed, expect Update");
	let post = out.diffs.iter().find(|d| d.kind() == DiffType::Update).unwrap().post().expect("post");
	let by_rank: BTreeMap<u32, (u64, f64)> = (0..post.len())
		.map(|i| {
			let r = (&layout, post, i);
			(
				read::<u32>(r, "rank").unwrap(),
				(read::<u64>(r, "trader").unwrap(), read::<f64>(r, "volume").unwrap()),
			)
		})
		.collect();
	assert_eq!(by_rank.get(&1).copied(), Some((100u64, 20.0)), "trader 100 now leads at 20, not 25");
}

#[test]
fn top_2_across_three_windows() {
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let out = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 100, 5.0))
			.insert(input_row(2, "BTC", 1, 200, 9.0))
			.insert(input_row(3, "BTC", 2, 300, 7.0))
			.build())
		.expect("apply");
	let post = out.diffs[0].post().expect("post");
	assert_eq!(post.len(), 2);
	let by_rank: BTreeMap<u32, (u64, f64)> = (0..post.len())
		.map(|i| {
			let r = (&layout, post, i);
			(
				read::<u32>(r, "rank").unwrap(),
				(read::<u64>(r, "trader").unwrap(), read::<f64>(r, "volume").unwrap()),
			)
		})
		.collect();
	assert_eq!(by_rank.get(&1).copied(), Some((200u64, 9.0)));
	assert_eq!(by_rank.get(&2).copied(), Some((300u64, 7.0)));
}

#[test]
fn vanishing_rank_emits_remove_at_high_water() {
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let _ = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 100, 5.0))
			.insert(input_row(2, "BTC", 1, 200, 9.0))
			.build())
		.expect("apply");
	// Emptying the newest window drops it from the buffer, which shifts rank 1 and leaves
	// rank 2 with nothing to name - that vacancy has to surface as a Remove.
	let out = h.apply(TestChangeBuilder::new().remove(input_row(2, "BTC", 1, 200, 9.0)).build()).expect("apply");
	let kinds: Vec<DiffType> = out.diffs.iter().map(|d| d.kind()).collect();
	assert!(kinds.contains(&DiffType::Update), "rank-1 changed identity, expect Update");
	assert!(kinds.contains(&DiffType::Remove), "rank-2 vanished, expect Remove");
}

#[test]
fn time_eviction_drops_oldest_window() {
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	// A fourth window pushes window 0 out of the 3 ms span, so window 0 and trader 100 with it must go.
	// Trader 100 carries the largest volume of the four on purpose: it outranks everyone while
	// window 0 is still buffered, so the assertions below can only hold once eviction has run.
	// With a smaller volume the expected top-2 would be identical whether or not anything was
	// evicted, and the test would pass against a driver that never buckets or never evicts.
	let out = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 100, 9.0))
			.insert(input_row(2, "BTC", 1, 200, 8.0))
			.insert(input_row(3, "BTC", 2, 300, 2.0))
			.insert(input_row(4, "BTC", 3, 400, 5.0))
			.build())
		.expect("apply");
	let post = out.diffs[0].post().expect("post");
	let by_rank: BTreeMap<u32, (u64, f64)> = (0..post.len())
		.map(|i| {
			let r = (&layout, post, i);
			(
				read::<u32>(r, "rank").unwrap(),
				(read::<u64>(r, "trader").unwrap(), read::<f64>(r, "volume").unwrap()),
			)
		})
		.collect();
	assert_eq!(by_rank.get(&1).copied(), Some((200u64, 8.0)));
	assert_eq!(by_rank.get(&2).copied(), Some((400u64, 5.0)), "window 0 evicted; trader 100 gone");
}

#[test]
fn buried_window_insert_accepted_while_drop_is_open() {
	// while the drop window has not elapsed, an insert into an older coordinate must still merge
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 2, 100, 5.0)).build()).expect("apply");
	let out = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 1, 999, 999.0)).build()).expect("apply");
	assert!(!out.diffs.is_empty(), "ungated rolling-top-k driver accepts late events");
}

struct SealedTopVolume;

impl OperatorMetadata for SealedTopVolume {
	const NAME: &'static str = "sealed_top_volume";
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

impl WindowedOperator for SealedTopVolume {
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
		ctx: &mut impl GuestContext<Windowed>,
		cols: &impl ColumnsView,
		rows: &[usize],
	) -> Result<Vec<Option<(String, (u64, f64))>>, SdkError> {
		TestTopVolume.extract(ctx, cols, rows)
	}

	fn new_accumulator(&self, _settings: &WindowSettings<ByDateTime>) -> KeyedInvertibleAccumulator<u64, Moments> {
		KeyedInvertibleAccumulator::default()
	}
}

impl Emit for SealedTopVolume {
	type Kinds = AllKinds;

	fn build_output(
		&self,
		group: &String,
		span: WindowSpan<ByDateTime>,
		value: &BTreeMap<u64, Moments>,
	) -> Option<BTreeMap<u32, TopOut>> {
		TestTopVolume.build_output(group, span, value)
	}
}

#[test]
fn a_stopped_feed_still_drains_group_meta_on_the_seal_timer() {
	// A group that stops reporting must still be forgotten, or a high-cardinality group key
	// grows without bound; nothing moves here after the initial batch except the flow watermark.
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<SealedTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(sealed_with())
		.build()
		.expect("harness");
	let _ = h
		.apply(TestChangeBuilder::new()
			.insert(input_row(1, "BTC", 0, 7, 10.0))
			.insert(input_row(2, "ETH", 0, 8, 50.0))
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
fn a_rolling_top_k_time_window_arms_a_seal_timer() {
	// a driver with a required window must always arm a seal timer
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(window_with())
		.build()
		.expect("harness");
	let _ = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 0, 7, 10.0)).build()).expect("apply");

	assert!(!h.armed_timers().is_empty(), "a windowed operator must arm a seal timer on its first insert");
}

#[test]
fn create_without_a_window_reports_flow_065() {
	// require_window must refuse a missing window before any row reaches the aggregator
	let Err(err) =
		InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new().with(ApplyWith::default()).build()
	else {
		panic!("create must refuse a missing window");
	};
	assert!(err.to_string().contains("FLOW_065"), "expected FLOW_065, got: {err}");
}

#[test]
fn create_with_the_wrong_window_kind_reports_flow_066() {
	// require_window must refuse a window kind this driver does not support
	let with = ApplyWith {
		window: Some(WindowKind::Tumbling {
			size: WindowSize::Duration(millis(60)),
		}),
		drop: None,
		immutable: None,
		forget: None,
	};
	let Err(err) = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new().with(with).build() else {
		panic!("create must refuse an unsupported window kind");
	};
	assert!(err.to_string().contains("FLOW_066"), "expected FLOW_066, got: {err}");
}

#[test]
fn a_top_k_operator_publishes_rolling_only_and_needs_pane() {
	// a top-k that hid its pane need would pass create and then fail every window at runtime
	assert_eq!(
		<TopKDriver<TestTopVolume> as MountedOperator>::WINDOW,
		WindowRequirements {
			takes_window: true,
			kinds: &["rolling"],
			domain: WindowSizeDomain::Time,
			needs_pane: true,
		}
	);
}

#[test]
fn a_dead_top_k_group_removes_every_ranked_row_on_its_timer() {
	// A dead group must remove every ranked row, otherwise the sink keeps a ranking nobody updates.
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(dead_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	h.apply(TestChangeBuilder::new()
		.insert(input_row(1, "BTC", 100, 7, 10.0))
		.insert(input_row(2, "BTC", 100, 8, 5.0))
		.build())
		.expect("apply");
	let decay: Vec<(DateTime, TimerKind)> =
		h.armed_timers().into_iter().filter(|t| t.key == b"rolling-decay").map(|t| (t.due, t.kind)).collect();
	assert_eq!(decay, vec![(DateTime::from_millis(103), TimerKind::Seal)]);

	let out = h
		.on_timer(DateTime::from_millis(103), TimerKind::Seal, b"rolling-decay")
		.expect("timer")
		.expect("the dead group must emit");

	let kinds: Vec<DiffType> = out.diffs.iter().map(|d| d.kind()).collect();
	assert_eq!(kinds, vec![DiffType::Remove]);
	let pre = out.diffs[0].pre().expect("pre");
	let by_rank: BTreeMap<u32, (u64, f64)> = (0..pre.len())
		.map(|i| {
			let r = (&layout, pre, i);
			(
				read::<u32>(r, "rank").unwrap(),
				(read::<u64>(r, "trader").unwrap(), read::<f64>(r, "volume").unwrap()),
			)
		})
		.collect();
	assert_eq!(by_rank, BTreeMap::from([(1, (7, 10.0)), (2, (8, 5.0))]));
}

#[test]
fn a_top_k_trade_dropped_behind_the_window_is_counted_in_the_sample() {
	// A dropped row the sample does not count never reaches system metrics, so late input stays invisible.
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(dead_with())
		.build()
		.expect("harness");
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 100, 7, 1.0)).build()).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(115)).expect("flow watermark");
	assert_eq!(
		h.sample().expect("a windowed operator reports a sample").drops.rows_in_sealed_windows,
		Some(0),
		"a windowed operator must report the reason at zero before anything is dropped"
	);

	h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 102, 7, 2.0)).build()).expect("apply");

	assert_eq!(
		h.sample().expect("a windowed operator reports a sample").drops.rows_in_sealed_windows,
		Some(1),
		"the one trade dropped behind the window must be counted exactly once"
	);
}

#[test]
fn a_top_k_trade_behind_the_window_is_dropped_and_a_trade_inside_it_revives_the_group() {
	// A trade behind clock minus size must never resurrect aged-out panes; one inside must restart from its own
	// pane.
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(dead_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 100, 7, 1.0)).build()).expect("apply");
	h.advance_flow_watermark(DateTime::from_millis(115)).expect("flow watermark");

	let behind = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 102, 7, 2.0)).build()).expect("apply");
	assert!(behind.diffs.is_empty(), "a trade behind the window must be dropped, got {:?}", behind.diffs.len());

	let inside = h.apply(TestChangeBuilder::new().insert(input_row(3, "BTC", 113, 7, 4.0)).build()).expect("apply");
	let kinds: Vec<DiffType> = inside.diffs.iter().map(|d| d.kind()).collect();
	assert_eq!(kinds, vec![DiffType::Insert]);
	let post = inside.diffs[0].post().expect("post");
	let r = (&layout, post, 0);
	assert_eq!((post.len(), read::<u64>(r, "trader").unwrap(), read::<f64>(r, "volume").unwrap()), (1, 7, 4.0));
}

#[test]
fn a_withdrawn_ranking_frees_the_row_numbers_of_its_ranked_rows() {
	// A mapping kept past withdrawal would hand a later ranking the old row number of a row the sink removed.
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(dead_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let first = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 100, 7, 10.0)).build()).expect("apply");
	let first_number =
		read::<u64>((&layout, first.diffs[0].post().expect("post"), 0), SystemColumn::RowNumbers.name())
			.expect("row number");

	let gone = h
		.on_timer(DateTime::from_millis(103), TimerKind::Seal, b"rolling-decay")
		.expect("timer")
		.expect("the dead group must emit");
	assert_eq!(gone.diffs.iter().map(|d| d.kind()).collect::<Vec<_>>(), vec![DiffType::Remove]);
	assert_eq!(
		read::<u64>((&layout, gone.diffs[0].pre().expect("pre"), 0), SystemColumn::RowNumbers.name())
			.expect("row number"),
		first_number
	);

	let again = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 200, 7, 4.0)).build()).expect("apply");
	assert_eq!(again.diffs.iter().map(|d| d.kind()).collect::<Vec<_>>(), vec![DiffType::Insert]);
	assert_ne!(
		read::<u64>((&layout, again.diffs[0].post().expect("post"), 0), SystemColumn::RowNumbers.name())
			.expect("row number"),
		first_number
	);
}

#[test]
fn a_group_row_lost_while_its_row_mapping_survives_updates_the_same_ranked_row() {
	// Inserting again under a surviving mapping would leave the sink with two rows for one ranked trader.
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(dead_with())
		.build()
		.expect("harness");
	let layout = output_layout(&h);
	let first = h.apply(TestChangeBuilder::new().insert(input_row(1, "BTC", 100, 7, 10.0)).build()).expect("apply");
	let first_number =
		read::<u64>((&layout, first.diffs[0].post().expect("post"), 0), SystemColumn::RowNumbers.name())
			.expect("row number");

	let kept = h
		.snapshot_state()
		.into_iter()
		.filter(|(key, _)| {
			OperatorStateKey::decode(key).is_none_or(|key| key.keyspace != KeyspaceId::ROLLING_META)
		})
		.collect();
	h.restore_state(kept);

	let again = h.apply(TestChangeBuilder::new().insert(input_row(2, "BTC", 100, 7, 5.0)).build()).expect("apply");
	assert_eq!(again.diffs.iter().map(|d| d.kind()).collect::<Vec<_>>(), vec![DiffType::Update]);
	let post = again.diffs[0].post().expect("post");
	assert_eq!(read::<u64>((&layout, post, 0), SystemColumn::RowNumbers.name()).expect("row number"), first_number);
	assert_eq!(read::<f64>((&layout, post, 0), "volume").unwrap(), 15.0);
}

#[test]
fn dead_top_k_groups_past_one_batch_at_one_instant_are_all_removed_by_the_decay_timer_alone() {
	// A fired decay timer must arm again while dead groups are left, otherwise a batch cap strands their rankings.
	let removed_by_timers = |groups: u64| {
		let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
			.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
			.with(dead_with())
			.build()
			.expect("harness");
		for group in 0..groups {
			h.apply(TestChangeBuilder::new()
				.insert(input_row(group + 1, &format!("G{group}"), 100, 7, 10.0))
				.build())
				.expect("apply");
		}
		let applied = h.history_len();
		h.advance_flow_watermark(DateTime::from_millis(1_000)).expect("flow watermark");
		let removed: usize = (applied..h.history_len())
			.flat_map(|index| h[index].diffs.iter())
			.filter(|diff| diff.kind() == DiffType::Remove)
			.map(|diff| diff.pre().expect("pre").len())
			.sum();
		let armed = h.armed_timers().iter().filter(|t| t.key == b"rolling-decay").count();
		(removed, armed)
	};

	assert_eq!(removed_by_timers(200), (200, 0), "precondition: dead groups within one batch must all be removed");
	assert_eq!(
		removed_by_timers(300),
		(300, 0),
		"dead groups past one batch must all be removed with no timer left"
	);
}

#[test]
fn dead_top_k_groups_past_the_old_batch_size_are_all_removed_by_one_decay_fire() {
	// One fire must remove every dead ranking, otherwise each extra round re-reads the backlog it already removed.
	let mut h = InProcessOperatorHarnessBuilder::<TopKDriver<TestTopVolume>>::new()
		.with_input_layout(operator_layout(input_fields()).expect("the input layout builds"))
		.with(dead_with())
		.build()
		.expect("harness");
	for group in 0..300u64 {
		h.apply(TestChangeBuilder::new()
			.insert(input_row(group + 1, &format!("G{group}"), 100, 7, 10.0))
			.build())
			.expect("apply");
	}
	let applied = h.history_len();

	let fired = h.advance_flow_watermark(DateTime::from_millis(1_000)).expect("flow watermark");

	let removed: usize = (applied..h.history_len())
		.flat_map(|index| h[index].diffs.iter())
		.filter(|diff| diff.kind() == DiffType::Remove)
		.map(|diff| diff.pre().expect("pre").len())
		.sum();
	assert_eq!((fired, removed), (1, 300), "300 dead rankings must be removed by a single fired timer");
}
