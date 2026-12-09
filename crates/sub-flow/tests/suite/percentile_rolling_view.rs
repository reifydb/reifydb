// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, ops::Range, sync::Arc};

use rand::{RngExt, SeedableRng, rngs::StdRng};
use reifydb::{
	Frame, WithSubsystem, embedded,
	testing::db::{TestDb, await_value},
};
use reifydb_codec::row::layout::RowLayout;
use reifydb_core::{
	common::{OnEmpty, WindowKind, WindowSize},
	interface::{catalog::flow::OperatorId, change::Change},
};
use reifydb_flow::context::FlowContext;
use reifydb_flow_async::operator::{
	HostOperator,
	window::operator::{WindowConfig, WindowOperator},
};
use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql::expression::parse_expression;
use reifydb_runtime::{RuntimeConfig, fatal::FatalConfig};
use reifydb_test_harness::assert::rows;
use reifydb_testing_chaos::operator::event::Row;
use reifydb_testing_flow::{generator, harness::Harness, rows::row_values};
use reifydb_testing_sdk::builders::row_layout;
use reifydb_value::value::{
	Value, datetime::DateTime, digest::Digest, duration::Duration, row_number::RowNumber, value_type::ValueType,
};

const PPM: u32 = 10_000;
const BASE_MS: i64 = 1_000_000;
const SIZE_MS: i64 = 10_000;

const TIMEOUT: Duration = Duration::from_seconds_const(60);
const SEED: u64 = 0xD16E_5744_0E2E;
const CHUNK: usize = 200;
const PER_STEP: usize = 4;
const STEP_SECS: usize = 5;
const FRAME_STEPS: i64 = 120;

const CALLS: &str = "n: math::count(latency), p50: stats::approx_percentile(latency, 0.5, 0.01), p99: stats::approx_percentile(latency, 0.99, 0.01)";

const VIEWS: [View; 2] = [
	View {
		name: "running",
		kind: FrameKind::Duration,
		with_min: false,
		with: "duration: 10m, pane: 1ms, drop: 1h",
	},
	View {
		name: "immutable",
		kind: FrameKind::Duration,
		with_min: true,
		with: "duration: 10m, pane: 1ms, drop: 1h, immutable: 5m",
	},
];

fn routines() -> Routines {
	let b = Routines::builder();
	let b = in_process_functions_default(b);
	let b = in_process_procedures_default(b);
	b.configure()
}

fn rolling_window(
	drop_span: Option<Duration>,
	immutable: Option<Duration>,
	aggregations: &'static [&'static str],
) -> Harness<WindowOperator> {
	Harness::new(move |runtime| {
		WindowOperator::new(WindowConfig {
			parent_layout: Some(input().user_layout().unwrap()),
			operator: OperatorId(1),
			kind: WindowKind::Rolling {
				size: WindowSize::Duration(Duration::from_milliseconds(SIZE_MS).unwrap()),
				lag: None,
				pane: None,
				on_empty: OnEmpty::Remove,
			},
			group_by: parse_expression("g").expect("group_by parses"),
			aggregations: aggregations
				.iter()
				.flat_map(|call| parse_expression(call).expect("aggregation parses"))
				.collect(),
			runtime_context: runtime,
			routines: routines(),
			drop: drop_span,
			immutable,
			ctx: Arc::new(FlowContext::default()),
		})
		.expect("the window operator must build")
		.with_input_layout(Some(input()))
	})
}

fn input() -> RowLayout {
	row_layout(&generator::shape()).expect("the generator shape has a layout")
}

fn row(number: u64, slot_ms: i64, value: i64) -> Row {
	let at = DateTime::from_epoch_millis(BASE_MS + slot_ms).expect("a row stamp is representable");
	generator::row(RowNumber(number), 1, value, at)
}

fn frame_percentile(frame: &BTreeMap<u64, (i64, i64)>, p: f64) -> Value {
	let mut digest = Digest::new(ValueType::Int64, PPM).unwrap();
	for (_, value) in frame.values() {
		digest.add_value(&Value::Int64(*value)).unwrap();
	}
	digest.percentile_value(p).unwrap()
}

fn median_of_slot_medians(frame: &BTreeMap<u64, (i64, i64)>) -> Value {
	let mut slots: BTreeMap<i64, Digest> = BTreeMap::new();
	for (slot, value) in frame.values() {
		slots.entry(*slot)
			.or_insert_with(|| Digest::new(ValueType::Int64, PPM).unwrap())
			.add_value(&Value::Int64(*value))
			.unwrap();
	}
	let mut outer = Digest::new(ValueType::Float64, PPM).unwrap();
	for slot in slots.values() {
		outer.add_value(&slot.percentile_value(0.5).unwrap()).unwrap();
	}
	outer.percentile_value(0.5).unwrap()
}

fn published(layout: &RowLayout, changes: &[Change], name: &str) -> Value {
	let post = changes
		.iter()
		.flat_map(|change| change.diffs.iter())
		.filter_map(|diff| diff.post())
		.next_back()
		.unwrap_or_else(|| panic!("the window published no row carrying {name}"));
	row_values(layout, post, name)[0].clone()
}

fn assert_reads_the_frame(
	layout: &RowLayout,
	changes: &[Change],
	frame: &BTreeMap<u64, (i64, i64)>,
	with_min: bool,
	step: &str,
) {
	let answer = frame_percentile(frame, 0.5);
	assert_ne!(
		median_of_slot_medians(frame),
		answer,
		"{step}: the fixture must make a percentile of per-slot percentiles differ from the frame's"
	);
	assert_eq!(
		published(layout, changes, "p50"),
		answer,
		"{step}: p50 must be read from one digest over the whole frame"
	);
	assert_eq!(
		published(layout, changes, "p99"),
		frame_percentile(frame, 0.99),
		"{step}: p99 over the whole frame"
	);
	if with_min {
		let min = frame.values().map(|(_, value)| *value).min().expect("the frame holds rows");
		assert_eq!(published(layout, changes, "lo"), Value::Int64(min), "{step}: min over the whole frame");
	}
}

fn insert_rows(
	harness: &mut Harness<WindowOperator>,
	frame: &mut BTreeMap<u64, (i64, i64)>,
	rows: &[(u64, i64, i64)],
) -> Change {
	frame.extend(rows.iter().map(|(number, slot, value)| (*number, (*slot, *value))));
	harness.apply(generator::insert(rows.iter().map(|(number, slot, value)| row(*number, *slot, *value)).collect()))
		.expect("the window applies an insert")
}

#[test]
fn a_rolling_percentile_is_read_from_one_frame_digest_never_from_per_slot_percentiles() {
	// A percentile of per-slot percentiles differs from the frame's on these rows, so a slot fold must fail.
	let percentiles: &[&str] =
		&["p50: stats::approx_percentile(v, 0.5, 0.01)", "p99: stats::approx_percentile(v, 0.99, 0.01)"];
	let next_to_a_min: &[&str] = &[
		"p50: stats::approx_percentile(v, 0.5, 0.01)",
		"lo: math::min(v)",
		"p99: stats::approx_percentile(v, 0.99, 0.01)",
	];
	let cases: [(Option<Duration>, &'static [&'static str], bool); 2] = [
		(Some(Duration::from_milliseconds(SIZE_MS).unwrap()), percentiles, false),
		(Some(Duration::from_milliseconds(SIZE_MS).unwrap()), next_to_a_min, true),
	];
	for (immutable, aggregations, with_min) in cases {
		let path = if with_min {
			"recombine"
		} else {
			"running"
		};
		let mut harness =
			rolling_window(Some(Duration::from_milliseconds(SIZE_MS).unwrap()), immutable, aggregations);
		let layout = harness
			.operator()
			.output_layout()
			.expect("the window builds its output layout")
			.expect("the window declares an output layout");
		let mut frame: BTreeMap<u64, (i64, i64)> = BTreeMap::new();

		let first = [
			(1, 0, 1),
			(2, 0, 2),
			(3, 0, 3),
			(4, 1_000, 40),
			(5, 1_000, 50),
			(6, 1_000, 60),
			(7, 2_000, 7),
			(8, 2_000, 80),
			(9, 2_000, 90),
		];
		let out = insert_rows(&mut harness, &mut frame, &first);
		assert_reads_the_frame(
			&layout,
			&[out],
			&frame,
			with_min,
			&format!("{path}: three slots of three rows"),
		);

		let out = harness.apply(generator::remove(vec![row(2, 0, 2)])).expect("the window applies a remove");
		frame.remove(&2);
		assert_reads_the_frame(
			&layout,
			&[out],
			&frame,
			with_min,
			&format!("{path}: a retraction inside the frame"),
		);

		let out = harness
			.apply(generator::update(vec![(row(6, 1_000, 60), row(6, 1_000, 65))]))
			.expect("the window applies an update");
		frame.insert(6, (1_000, 65));
		assert_reads_the_frame(
			&layout,
			&[out],
			&frame,
			with_min,
			&format!("{path}: an update inside the frame"),
		);

		let out = insert_rows(&mut harness, &mut frame, &[(10, 3_000, 5), (11, 3_000, 6), (12, 3_000, 8)]);
		assert_reads_the_frame(&layout, &[out], &frame, with_min, &format!("{path}: a fourth slot"));

		let aged_out = harness.settle_timers(BASE_MS + SIZE_MS).expect("the seal timers fire");
		frame.retain(|_, (slot, _)| *slot > 0);
		assert_reads_the_frame(
			&layout,
			&aged_out,
			&frame,
			with_min,
			&format!("{path}: the oldest slot evicted"),
		);

		let out =
			harness.apply(generator::remove(vec![row(11, 3_000, 6)])).expect("the window applies a remove");
		frame.remove(&11);
		assert_reads_the_frame(
			&layout,
			&[out],
			&frame,
			with_min,
			&format!("{path}: a retraction after an eviction"),
		);
	}
}

#[derive(Clone, Copy, PartialEq, Debug)]
enum FrameKind {
	Duration,
}

struct View {
	name: &'static str,
	kind: FrameKind,
	with_min: bool,
	with: &'static str,
}

impl View {
	fn calls(&self) -> String {
		if self.with_min {
			format!("{CALLS}, lo: math::min(latency)")
		} else {
			CALLS.to_string()
		}
	}

	fn names(&self) -> Vec<&'static str> {
		if self.with_min {
			vec!["n", "p50", "p99", "lo"]
		} else {
			vec!["n", "p50", "p99"]
		}
	}
}

#[derive(Default)]
struct Model {
	table: BTreeMap<usize, (i32, Option<f64>)>,
	newest_step: usize,
}

fn runtime() -> RuntimeConfig {
	RuntimeConfig::default().fatal(FatalConfig::disarmed())
}

fn memory() -> TestDb {
	TestDb::from(
		embedded::memory()
			.with_runtime_config(runtime())
			.with_flow(|f| f)
			.build()
			.expect("build memory db with flow"),
	)
}

fn literal(latency: Option<f64>) -> String {
	match latency {
		Some(value) => format!("{value:?}"),
		None => "none".to_string(),
	}
}

fn latency(rng: &mut StdRng) -> Option<f64> {
	match rng.random_range(0..10) {
		0 => None,
		1 => Some(0.0),
		_ => Some(rng.random_range(-4_000..400_000i64) as f64 * 0.25),
	}
}

fn insert(db: &TestDb, model: &mut Model, ids: Range<usize>, rng: &mut StdRng) {
	let rows: Vec<(usize, i32, Option<f64>)> = ids.map(|id| (id, rng.random_range(1..5), latency(rng))).collect();
	for chunk in rows.chunks(CHUNK) {
		let literals: Vec<String> = chunk
			.iter()
			.map(|(id, group, latency)| {
				let step = id / PER_STEP;
				let secs = step * STEP_SECS;
				format!(
					r#"{{ id: {id}, g: {group}, step: {step}, ts: "2026-01-01T{:02}:{:02}:{:02}Z", latency: {} }}"#,
					secs / 3_600,
					secs / 60 % 60,
					secs % 60,
					literal(*latency)
				)
			})
			.collect();
		db.command(&format!("INSERT app::t [{}]", literals.join(", ")));
		for (id, group, latency) in chunk {
			model.table.insert(*id, (*group, *latency));
			model.newest_step = model.newest_step.max(id / PER_STEP);
		}
	}
}

fn delete(db: &TestDb, model: &mut Model, ids: Range<usize>) {
	db.command(&format!("DELETE app::t FILTER {{ id >= {} and id < {} }}", ids.start, ids.end));
	for id in ids {
		model.table.remove(&id);
	}
}

fn update_latency(db: &TestDb, model: &mut Model, ids: Range<usize>, latency: Option<f64>) {
	db.command(&format!(
		"UPDATE app::t {{ latency: {} }} FILTER {{ id >= {} and id < {} }}",
		literal(latency),
		ids.start,
		ids.end
	));
	for id in ids {
		if let Some((_, held)) = model.table.get_mut(&id) {
			*held = latency;
		}
	}
}

fn move_group(db: &TestDb, model: &mut Model, ids: Range<usize>, from: i32, to: i32) {
	db.command(&format!(
		"UPDATE app::t {{ g: {to} }} FILTER {{ g == {from} and id >= {} and id < {} }}",
		ids.start, ids.end
	));
	for id in ids {
		if let Some((group, _)) = model.table.get_mut(&id)
			&& *group == from
		{
			*group = to;
		}
	}
}

fn keyed(frames: &[Frame], values: &[&str]) -> Vec<(String, Vec<Value>)> {
	let mut out: Vec<(String, Vec<Value>)> = rows(frames)
		.into_iter()
		.map(|row| {
			let cell = |name: &str| {
				row.iter()
					.find(|(column, _)| column == name)
					.map(|(_, value)| value.clone())
					.unwrap_or_else(|| panic!("row has no column {name}: {row:?}"))
			};
			(cell("g").to_string(), values.iter().map(|name| cell(name)).collect())
		})
		.collect();
	out.sort_by(|a, b| a.0.cmp(&b.0));
	out
}

fn declare(db: &TestDb, kind: FrameKind) {
	db.admin("CREATE NAMESPACE app");
	db.admin(
		"CREATE TABLE app::t { id: int32, g: int32, step: int32, ts: datetime, latency: Option(float64) } with { time: event(ts) }",
	);
	for view in VIEWS.iter().filter(|view| view.kind == kind) {
		let columns = view
			.names()
			.iter()
			.map(|name| match *name {
				"n" => "n: int64".to_string(),
				name => format!("{name}: Option(float64)"),
			})
			.collect::<Vec<_>>()
			.join(", ");
		db.admin(&format!(
			"CREATE DEFERRED VIEW app::{} {{ g: int32, {columns} }} AS {{ FROM app::t | window rolling {{ {} }} with {{ {} }} by {{ g }} }}",
			view.name,
			view.calls(),
			view.with
		));
	}
}

fn frame_source(model: &Model, kind: FrameKind) -> String {
	match kind {
		FrameKind::Duration => {
			format!("FROM app::t | filter {{ step > {} }}", model.newest_step as i64 - FRAME_STEPS)
		}
	}
}

fn assert_views_match_the_frame(db: &TestDb, model: &Model, kind: FrameKind, step: &str) {
	assert!(db.await_all_flows(TIMEOUT), "{step}: the flows must process every change");
	let source = frame_source(model, kind);
	for view in VIEWS.iter().filter(|view| view.kind == kind) {
		let names = view.names();
		let batch = format!("{source} | aggregate {{ {} }} by {{ g }}", view.calls());
		let expected = keyed(&db.query(&batch), &names);
		assert!(!expected.is_empty(), "{step}: the batch query {batch} must not be empty");
		let whole =
			keyed(&db.query(&format!("FROM app::t | aggregate {{ {} }} by {{ g }}", view.calls())), &names);
		assert_ne!(expected, whole, "{step}: the frame must have dropped rows, or eviction goes untested");
		let got = await_value(expected.clone(), TIMEOUT, || {
			keyed(&db.query(&format!("FROM app::{}", view.name)), &names)
		});
		assert_eq!(got, expected, "{step}: app::{} must equal {batch}", view.name);
	}
}

fn rolling_cycle(kind: FrameKind) {
	let db = memory();
	declare(&db, kind);
	let mut model = Model::default();
	let mut rng = StdRng::seed_from_u64(SEED);

	insert(&db, &mut model, 0..800, &mut rng);
	assert_views_match_the_frame(&db, &model, kind, "insert the first half");

	insert(&db, &mut model, 800..1600, &mut rng);
	assert_views_match_the_frame(&db, &model, kind, "insert the second half");

	delete(&db, &mut model, 1500..1540);
	delete(&db, &mut model, 300..340);
	assert_views_match_the_frame(&db, &model, kind, "delete inside and outside the frame");

	update_latency(&db, &mut model, 1560..1580, Some(123456.5));
	update_latency(&db, &mut model, 1400..1420, Some(-7.25));
	update_latency(&db, &mut model, 1000..1020, Some(3.5));
	assert_views_match_the_frame(&db, &model, kind, "update inside, at the edge of and outside the frame");

	update_latency(&db, &mut model, 1450..1470, None);
	move_group(&db, &mut model, 1580..1600, 1, 2);
	assert_views_match_the_frame(&db, &model, kind, "update to none and move rows into another group");

	insert(&db, &mut model, 1600..2000, &mut rng);
	assert_views_match_the_frame(&db, &model, kind, "insert past the frame");
}

#[test]
fn a_duration_rolling_percentile_view_equals_batch_over_the_frame_through_inserts_deletes_and_updates() {
	// A running digest that misses an eviction or a retraction answers from rows the frame no longer holds.
	rolling_cycle(FrameKind::Duration);
}
