// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

//! Every operator that retracts a row must retract the row it previously published.
//!
//! No view-level check can see this: `Session` keeps only the `post`, and both the view sink and the
//! aggregation operator reconcile against their own stored state. Measured, not assumed - making
//! `MapOperator` publish `post` as its own `pre` passed all 32 iterations of `map_chaos`.
//!
//! It matters because chaindex `block_trade` builds its retraction from `pre` verbatim, downstream of
//! a join with no view boundary between them.
//!
//! Here rather than in `tests/chaos.rs` because `make test-workspace` does not pass `--features
//! chaos`, and this belongs in the default gate.

use std::sync::Arc;

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_core::{
	common::{WindowKind, WindowSize},
	interface::{
		catalog::flow::OperatorId,
		change::{Change, Diff},
	},
};
use reifydb_flow::{
	context::FlowContext,
	operator::{extend::ExtendOperator, filter::FilterOperator, map::MapOperator},
};
use reifydb_flow_async::operator::{
	HostOperator,
	aggregation::operator::AggregateOperator,
	distinct::operator::DistinctOperator,
	gate::GateOperator,
	take::TakeOperator,
	window::operator::{WindowConfig, WindowOperator},
};
use reifydb_routine::{function::in_process_functions_default, procedure::in_process_procedures_default};
use reifydb_routine_abi::registry::Routines;
use reifydb_rql_compiler::expression::parse_expression;
use reifydb_testing_flow::{generator, harness::Harness, rows::row_values};
use reifydb_testing_sdk::builders::row_layout;
use reifydb_value::value::{Value, datetime::DateTime, duration::Duration, row_number::RowNumber};

const SUBJECT: OperatorId = OperatorId(1);

// Past the epoch, so a row that lost its stamp is visibly different from one that kept it.
const BASE_MS: i64 = 1_000_000;

const SECS: i64 = 60;

fn routines() -> Routines {
	let b = Routines::builder();
	let b = in_process_functions_default(b);
	let b = in_process_procedures_default(b);
	b.configure()
}

fn input() -> RowLayout {
	row_layout(&generator::shape()).expect("the generator shape has a layout")
}

fn source() -> Option<RowLayout> {
	Some(input().user_layout().unwrap())
}

fn row(number: u64, group: i32, value: i64) -> reifydb_testing_chaos::operator::event::Row {
	let at = DateTime::from_epoch_millis(BASE_MS + i64::try_from(number).expect("row number fits in i64 millis"))
		.expect("a row stamp is representable");
	generator::row(RowNumber(number), group, value, at)
}

fn output_layout<O: HostOperator>(harness: &Harness<O>) -> RowLayout {
	harness.operator()
		.output_layout()
		.expect("the operator builds its output layout")
		.expect("the operator declares an output layout")
}

fn values(layout: &RowLayout, rows: &[Row]) -> Vec<Value> {
	layout.columns()
		.iter()
		.filter(|column| !column.name.starts_with('#'))
		.map(|column| row_values(layout, rows, &column.name)[0].clone())
		.collect()
}

// Exactly one: several updates in answer to a single-row update is a shape this makes no claim
// about, and reading the first would hide it.
#[track_caller]
fn sole_update(layout: &RowLayout, out: &Change, who: &str) -> (Vec<Value>, Vec<Value>) {
	let mut found = None;
	for diff in out.diffs.iter() {
		if let Diff::Update {
			pre,
			post,
			..
		} = diff
		{
			assert!(found.is_none(), "{who} published more than one update: {:?}", out.diffs);
			found = Some((values(layout, pre), values(layout, post)));
		}
	}
	found.unwrap_or_else(|| panic!("{who} published no update at all: {:?}", out.diffs))
}

#[track_caller]
fn retracts_the_previous_row(
	who: &str,
	layout: &RowLayout,
	out: &Change,
	expected_pre: &[Value],
	expected_post: &[Value],
) {
	// Guards the fixture, not the operator: a pre equal to post would satisfy the real assertion
	// without exercising anything.
	assert_ne!(expected_pre, expected_post, "{who}: the fixture must change something");

	let (pre, post) = sole_update(layout, out, who);
	assert_eq!(pre, expected_pre, "{who}: the update must retract the row as previously published");
	assert_eq!(post, expected_post, "{who}: and publish the row as it now stands");
}

#[test]
fn an_aggregate_update_retracts_the_total_it_previously_published() {
	// A consumer nets `post` minus `pre`; a pre equal to post nets zero and the group's contribution
	// never moves.
	let mut harness = Harness::new(|runtime| {
		AggregateOperator::new(
			source(),
			SUBJECT,
			parse_expression("g").expect("group_by parses"),
			parse_expression("total: math::sum(v)").expect("aggregation parses"),
			routines(),
			runtime,
		)
		.expect("the aggregate operator must build")
		.with_input_layout(Some(input()))
	});

	harness.apply(generator::insert(vec![row(1, 1, 10), row(2, 1, 5)])).expect("seed applies");
	let out = harness.apply(generator::update(vec![(row(1, 1, 10), row(1, 1, 40))])).expect("update applies");

	retracts_the_previous_row(
		"aggregate",
		&output_layout(&harness),
		&out,
		&[Value::Int32(1), Value::Int128(15)],
		&[Value::Int32(1), Value::Int128(45)],
	);
}

#[test]
fn a_distinct_update_retracts_the_row_it_previously_published() {
	// Row 2 outranks row 1 on the key, so `pre` must be row 2's old content and not row 1's.
	let mut harness = Harness::new(|runtime| {
		DistinctOperator::new(
			Some(input()),
			SUBJECT,
			parse_expression("g").expect("the distinct key parses"),
			routines(),
			runtime,
			Arc::new(FlowContext::default()),
		)
		.expect("the distinct operator must build")
	});

	harness.apply(generator::insert(vec![row(1, 1, 10), row(2, 1, 20)])).expect("seed applies");
	let out = harness.apply(generator::update(vec![(row(2, 1, 20), row(2, 1, 30))])).expect("update applies");

	retracts_the_previous_row(
		"distinct",
		&output_layout(&harness),
		&out,
		&[Value::Int32(1), Value::Int64(20)],
		&[Value::Int32(1), Value::Int64(30)],
	);
}

#[test]
fn a_take_update_retracts_the_row_it_previously_published() {
	// Limit above the corpus, so nothing is evicted and `pre` is isolated from the eviction machinery.
	let mut harness = Harness::new(|_| TakeOperator::new(Some(input()), SUBJECT, 8));

	harness.apply(generator::insert(vec![row(1, 1, 10)])).expect("seed applies");
	let out = harness.apply(generator::update(vec![(row(1, 1, 10), row(1, 1, 70))])).expect("update applies");

	retracts_the_previous_row(
		"take",
		&output_layout(&harness),
		&out,
		&[Value::Int32(1), Value::Int64(10)],
		&[Value::Int32(1), Value::Int64(70)],
	);
}

#[test]
fn a_gate_update_retracts_the_row_it_previously_published() {
	// Both values clear the threshold, so this is an in-result update rather than a crossing.
	let mut harness = Harness::new(|runtime| {
		GateOperator::new(
			Some(input()),
			SUBJECT,
			parse_expression("v > 50").expect("the gate condition parses"),
			routines(),
			runtime,
			Arc::new(FlowContext::default()),
		)
		.expect("the gate operator must build")
	});

	harness.apply(generator::insert(vec![row(1, 1, 60)])).expect("seed applies");
	let out = harness.apply(generator::update(vec![(row(1, 1, 60), row(1, 1, 80))])).expect("update applies");

	retracts_the_previous_row(
		"gate",
		&output_layout(&harness),
		&out,
		&[Value::Int32(1), Value::Int64(60)],
		&[Value::Int32(1), Value::Int64(80)],
	);
}

#[test]
fn a_filter_update_retracts_the_row_it_previously_published() {
	// Both values pass. Crossings are membership changes the chaos sweeps already cover; `pre` is what
	// they cannot see.
	let mut harness = Harness::new(|runtime| {
		FilterOperator::new(
			Some(input()),
			SUBJECT,
			parse_expression("v > 50").expect("the predicate parses"),
			routines(),
			runtime,
			Arc::new(FlowContext::default()),
		)
		.expect("the filter operator must build")
	});

	harness.apply(generator::insert(vec![row(1, 1, 60)])).expect("seed applies");
	let out = harness.apply(generator::update(vec![(row(1, 1, 60), row(1, 1, 80))])).expect("update applies");

	retracts_the_previous_row(
		"filter",
		&output_layout(&harness),
		&out,
		&[Value::Int32(1), Value::Int64(60)],
		&[Value::Int32(1), Value::Int64(80)],
	);
}

#[test]
fn a_map_update_retracts_the_projection_it_previously_published() {
	// The mutation that survived the whole single-operator sweep. The derived column must move too: a
	// map projecting only the post gives 160 on both halves.
	let mut harness = Harness::new(|runtime| {
		let mut exprs = parse_expression("g").expect("parses");
		exprs.extend(parse_expression("doubled: v * 2").expect("parses"));
		MapOperator::new(source(), SUBJECT, exprs, routines(), runtime, Arc::new(FlowContext::default()))
			.expect("the map operator must build")
			.with_input_layout(Some(input()))
	});

	harness.apply(generator::insert(vec![row(1, 1, 60)])).expect("seed applies");
	let out = harness.apply(generator::update(vec![(row(1, 1, 60), row(1, 1, 80))])).expect("update applies");

	retracts_the_previous_row(
		"map",
		&output_layout(&harness),
		&out,
		&[Value::Int32(1), Value::Int128(120)],
		&[Value::Int32(1), Value::Int128(160)],
	);
}

#[test]
fn an_extend_update_retracts_the_row_it_previously_published() {
	// Payload and derived column must both move; a derived column computed only from `post` leaves 160
	// beside a payload of 60.
	let mut harness = Harness::new(|runtime| {
		ExtendOperator::new(
			source(),
			SUBJECT,
			parse_expression("doubled: v * 2").expect("parses"),
			routines(),
			runtime,
			Arc::new(FlowContext::default()),
		)
		.expect("the extend operator must build")
		.with_input_layout(Some(input()))
	});

	harness.apply(generator::insert(vec![row(1, 1, 60)])).expect("seed applies");
	let out = harness.apply(generator::update(vec![(row(1, 1, 60), row(1, 1, 80))])).expect("update applies");

	retracts_the_previous_row(
		"extend",
		&output_layout(&harness),
		&out,
		&[Value::Int32(1), Value::Int64(60), Value::Int128(120)],
		&[Value::Int32(1), Value::Int64(80), Value::Int128(160)],
	);
}

#[test]
fn a_window_update_retracts_the_total_it_previously_published() {
	// Both rows sit in one 60s window, so the update moves the total instead of opening a second.
	let mut harness = Harness::new(|runtime| {
		WindowOperator::new(WindowConfig {
			parent_layout: source(),
			operator: SUBJECT,
			kind: WindowKind::Tumbling {
				size: WindowSize::Duration(Duration::from_seconds(SECS).expect("representable")),
			},
			group_by: parse_expression("g").expect("group_by parses"),
			aggregations: parse_expression("total: math::sum(v)").expect("aggregation parses"),
			runtime_context: runtime,
			routines: routines(),
			drop: None,
			immutable: None,
			ctx: Arc::new(FlowContext::default()),
		})
		.expect("the window operator must build")
		.with_input_layout(Some(input()))
	});

	harness.apply(generator::insert(vec![row(1, 1, 10), row(2, 1, 5)])).expect("seed applies");
	let out = harness.apply(generator::update(vec![(row(1, 1, 10), row(1, 1, 40))])).expect("update applies");

	retracts_the_previous_row(
		"window",
		&output_layout(&harness),
		&out,
		&[Value::Int32(1), Value::Int128(15)],
		&[Value::Int32(1), Value::Int128(45)],
	);
}

// The join reads which side a diff belongs to off the diff's own origin, so its changes have to be
// tagged before they mean anything. Its own module to keep that machinery away from the rest.
mod join {
	use std::sync::Arc;

	use reifydb_codec::row::{layout::RowLayout, view::Row};
	use reifydb_core::{
		common::{ChangeVersion, CommitVersion, JoinType},
		interface::{
			catalog::flow::OperatorId,
			change::{Change, ChangeOrigin, Diff},
		},
		operator_with::Emit,
		row::JoinPick,
		value::rows::typed_column,
	};
	use reifydb_flow::context::FlowContext;
	use reifydb_flow_async::operator::join::operator::{JoinOperator, JoinSideConfig};
	use reifydb_rql_compiler::expression::parse_expression;
	use reifydb_test_harness::engine::TestEngine;
	use reifydb_testing_flow::{
		harness::Harness,
		rows::{layout_of, rows_of},
	};
	use reifydb_value::{
		fragment::Fragment,
		value::{
			Value,
			datetime::DateTime,
			system_columns::SystemColumn,
			value_type::{ValueType, type_spec::TypeSpec},
		},
	};

	use super::{output_layout, values};

	const LEFT: OperatorId = OperatorId(1);
	const RIGHT: OperatorId = OperatorId(2);
	const JOIN: OperatorId = OperatorId(3);

	const LEFT_COLUMNS: [(&str, TypeSpec); 3] = [
		("lid", TypeSpec::bare(ValueType::Int64)),
		("k", TypeSpec::bare(ValueType::Int32)),
		("lv", TypeSpec::bare(ValueType::Int64)),
	];
	const RIGHT_COLUMNS: [(&str, TypeSpec); 3] = [
		("rid", TypeSpec::bare(ValueType::Int64)),
		("k", TypeSpec::bare(ValueType::Int32)),
		("rv", TypeSpec::bare(ValueType::Int64)),
	];

	// The left payload's index in the joined row. Computing it from the side widths is how the
	// first version of this silently asserted against the right side's key column instead.
	const LV: usize = 2;

	// Every cell, so a strategy cannot be added or re-routed without this noticing it is uncovered.
	const MATRIX: [(bool, bool, bool); 8] = [
		(false, false, false),
		(false, false, true),
		(false, true, false),
		(false, true, true),
		(true, false, false),
		(true, false, true),
		(true, true, false),
		(true, true, true),
	];

	fn side_layout(spec: &[(&str, TypeSpec)]) -> RowLayout {
		let mut columns: Vec<(&str, TypeSpec)> = spec.to_vec();
		columns.extend([
			(SystemColumn::RowNumbers.name(), TypeSpec::bare(ValueType::Uint64)),
			(SystemColumn::CreatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
			(SystemColumn::UpdatedAt.name(), TypeSpec::bare(ValueType::DateTime)),
			(SystemColumn::Time.name(), TypeSpec::bare(ValueType::DateTime)),
		]);
		layout_of(&columns)
	}

	fn schema(spec: &[(&str, TypeSpec)]) -> RowLayout {
		RowLayout::overlay(spec.iter().map(|(name, ty)| {
			let (field_type, _) = typed_column(
				Some(ty.clone()),
				Vec::new(),
				&|| Fragment::internal("none"),
				|row, expected, found| {
					panic!("{name} row {row} holds a {found} value, the column is {expected}")
				},
			)
			.unwrap();
			(name.to_string(), field_type)
		}))
		.unwrap()
	}

	fn row(spec: &[(&str, TypeSpec); 3], number: u64, key: i32, value: i64) -> Vec<Row> {
		let at = DateTime::from_millis(
			1_000_000 + i64::try_from(number).expect("row number fits in i64 millis"),
		);
		let cells = vec![
			(spec[0].0, Value::Int64(number as i64)),
			(spec[1].0, Value::Int32(key)),
			(spec[2].0, Value::Int64(value)),
			(SystemColumn::RowNumbers.name(), Value::Uint64(number)),
			(SystemColumn::CreatedAt.name(), Value::DateTime(at)),
			(SystemColumn::UpdatedAt.name(), Value::DateTime(at)),
			(SystemColumn::Time.name(), Value::DateTime(at)),
		];
		let layout = side_layout(spec);
		rows_of(&layout, vec![cells])
	}

	fn tagged(mut diff: Diff, origin: OperatorId) -> Diff {
		diff.set_origin(Some(ChangeOrigin::Flow(origin)));
		diff
	}

	fn change(diffs: Vec<Diff>) -> Change {
		Change::from_flow(LEFT, ChangeVersion::from(CommitVersion(1)), diffs, DateTime::default())
	}

	fn label(outer: bool, latest: bool, snapshot: bool) -> String {
		let mut out = String::from(match outer {
			true => "left",
			false => "inner",
		});
		if latest {
			out.push_str("+latest");
		}
		if snapshot {
			out.push_str("+snapshot");
		}
		out
	}

	fn build(engine: &TestEngine, outer: bool, latest: bool, snapshot: bool) -> JoinOperator {
		JoinOperator::new(
			JoinSideConfig {
				operator: LEFT,
				exprs: parse_expression("k").expect("left key parses"),
				layout: schema(&LEFT_COLUMNS),
			},
			JoinSideConfig {
				operator: RIGHT,
				exprs: parse_expression("k").expect("right key parses"),
				layout: schema(&RIGHT_COLUMNS),
			},
			JOIN,
			match outer {
				true => JoinType::Left,
				false => JoinType::Inner,
			},
			None,
			engine.executor().routines.clone(),
			engine.executor().runtime_context.clone(),
			match snapshot {
				true => Emit::Off,
				false => Emit::On,
			},
			false,
			latest.then(JoinPick::latest),
			None,
			None,
			Arc::new(FlowContext::default()),
		)
		.expect("the join operator must build")
		.with_input_layouts(Some(side_layout(&LEFT_COLUMNS)), Some(side_layout(&RIGHT_COLUMNS)))
	}

	// Seeds a right slot, joins a left row, then updates the left row. Returns what the join first
	// published and the change the update produced.
	fn drive(outer: bool, latest: bool, snapshot: bool) -> (RowLayout, Vec<Value>, Change) {
		let mut harness = Harness::with_engine(|engine, _| build(engine, outer, latest, snapshot));
		let layout = output_layout(&harness);
		harness.apply(change(vec![tagged(Diff::insert(row(&RIGHT_COLUMNS, 100, 1, 10)), RIGHT)]))
			.expect("the right side seeds");
		let inserted = harness
			.apply(change(vec![tagged(Diff::insert(row(&LEFT_COLUMNS, 1, 1, 7)), LEFT)]))
			.expect("the left row joins");
		let published = values(
			&layout,
			inserted.diffs.iter().filter_map(|diff| diff.post()).next().expect("a matched insert"),
		);
		let updated = harness
			.apply(change(vec![tagged(
				Diff::update(row(&LEFT_COLUMNS, 1, 1, 7), row(&LEFT_COLUMNS, 1, 1, 8)),
				LEFT,
			)]))
			.expect("the left row updates");
		(layout, published, updated)
	}

	// A left update reaches the output as an Update in some strategies and as Remove-then-Insert in
	// others. Both encode the same change, so the property is stated over whichever the strategy
	// chose.
	fn retraction_and_publication(layout: &RowLayout, out: &Change, who: &str) -> (Vec<Value>, Vec<Value>) {
		let mut retracted = None;
		let mut published = None;
		for diff in out.diffs.iter() {
			if let Some(pre) = diff.pre().map(|rows| values(layout, rows)) {
				assert!(retracted.is_none(), "{who} retracted twice: {:?}", out.diffs);
				retracted = Some(pre);
			}
			if let Some(post) = diff.post().map(|rows| values(layout, rows)) {
				assert!(published.is_none(), "{who} published twice: {:?}", out.diffs);
				published = Some(post);
			}
		}
		(
			retracted.unwrap_or_else(|| panic!("{who} retracted nothing: {:?}", out.diffs)),
			published.unwrap_or_else(|| panic!("{who} published nothing: {:?}", out.diffs)),
		)
	}

	#[test]
	fn every_join_strategy_retracts_the_joined_row_it_previously_published() {
		// The right side is held still, so this isolates the left half. That a retraction carries the
		// right value the emission used even after the right side moves is the harder property, held by
		// snapshot_join_retraction.rs.
		for (outer, latest, snapshot) in MATRIX {
			let who = label(outer, latest, snapshot);
			let (layout, published, updated) = drive(outer, latest, snapshot);
			assert_eq!(
				published[LV],
				Value::Int64(7),
				"{who}: fixture - the left payload must sit at {LV}"
			);

			let mut expected = published.clone();
			expected[LV] = Value::Int64(8);

			let (retracted, republished) = retraction_and_publication(&layout, &updated, &who);
			assert_eq!(
				retracted, published,
				"{who}: the retraction must carry the row previously published"
			);
			assert_eq!(republished, expected, "{who}: and the publication must carry the updated row");
		}
	}

	#[test]
	fn no_join_strategy_publishes_a_row_less_diff() {
		// Regression. `Emitted::published` gated on an emptiness check that asked whether there were
		// any COLUMNS, not any rows - and `retain_rows` with an empty index list returns the full column
		// set with zero rows in it. Every publish where all identities were fresh therefore carried a
		// second, row-less Update, and `snapshot` without `latest` was where it reached the output.
		//
		// Invisible to the chaos matrix, which drives those cells and passes: folding a row-less diff
		// changes nothing a view comparison looks at.
		//
		// The insert is checked as well as the update because the same partition runs on both, and only
		// the update path happened to surface it.
		for (outer, latest, snapshot) in MATRIX {
			let who = label(outer, latest, snapshot);
			let mut harness = Harness::with_engine(|engine, _| build(engine, outer, latest, snapshot));

			harness.apply(change(vec![tagged(Diff::insert(row(&RIGHT_COLUMNS, 100, 1, 10)), RIGHT)]))
				.expect("the right side seeds");
			let inserted = harness
				.apply(change(vec![tagged(Diff::insert(row(&LEFT_COLUMNS, 1, 1, 7)), LEFT)]))
				.expect("the left row joins");
			let updated = harness
				.apply(change(vec![tagged(
					Diff::update(row(&LEFT_COLUMNS, 1, 1, 7), row(&LEFT_COLUMNS, 1, 1, 8)),
					LEFT,
				)]))
				.expect("the left row updates");

			for (stage, out) in [("insert", &inserted), ("update", &updated)] {
				for diff in out.diffs.iter() {
					let rows = diff.pre().map(|c| c.len()).unwrap_or(0)
						+ diff.post().map(|c| c.len()).unwrap_or(0);
					assert!(rows > 0, "{who}: the {stage} published a row-less diff: {diff:?}");
				}
			}
		}
	}
}

// A source's only work is dictionary decode, and its own chaos sweep cannot see half of it: a folded
// view keys an update's `pre` by row number and never reads its values. Measured, not assumed -
// decoding `post` but not `pre` passes all 160 iterations of the source sweeps.
mod source {
	use reifydb_codec::row::{layout::RowLayout, shape::RowFamily, view::Row};
	use reifydb_core::{
		common::{ChangeVersion, CommitVersion, TimeSource},
		interface::{
			catalog::{
				flow::OperatorId,
				id::{
					buffer::RingBufferId,
					object::{NamespaceId, TableId, ViewId},
				},
				ringbuffer::RingBuffer,
				series::SeriesKey,
				table::Table,
				view::{SeriesView, View, ViewKind},
			},
			change::{Change, Diff},
		},
		value::rows::{typed_column, typed_rows},
	};
	use reifydb_flow::operator::source::SourceOperator;
	use reifydb_flow_async::operator::{HostOperator, OperatorOutput, host::HostContext};
	use reifydb_test_harness::engine::TestEngine;
	use reifydb_testing_flow::harness::Harness;
	use reifydb_value::{
		error::ValueError,
		fragment::Fragment,
		value::{
			Value,
			datetime::DateTime,
			dictionary::{DictionaryEntryId, DictionaryId},
			system_columns::SystemColumn,
			value_type::{ValueType, field::FieldType, interned::TypeRef, type_spec::TypeSpec},
		},
	};

	use super::values;

	const SOURCE: OperatorId = OperatorId(0);

	// Two different symbols, so a `pre` built from `post` is a value mismatch and not merely an
	// undecoded id.
	const BEFORE: &str = "sol";
	const AFTER: &str = "eth";

	fn table() -> Table {
		Table {
			id: TableId(7),
			namespace: NamespaceId(1),
			name: "src".to_string(),
			columns: vec![],
			primary_key: None,
			partition_by: vec![],
			time: TimeSource::Processing,
		}
	}

	fn ringbuffer() -> RingBuffer {
		RingBuffer {
			id: RingBufferId(11),
			namespace: NamespaceId(1),
			name: "src".to_string(),
			columns: vec![],
			primary_key: None,
			capacity: 64,
			partition_by: vec![],
			time: TimeSource::Processing,
		}
	}

	fn series_view() -> View {
		View::Series(SeriesView {
			id: ViewId(42),
			namespace: NamespaceId(1),
			name: "src".to_string(),
			kind: ViewKind::Deferred,
			columns: vec![],
			primary_key: None,
			partition_by: vec![],
			key: SeriesKey::Integer {
				column: "v".to_string(),
			},
			tag: None,
			sort: vec![],
		})
	}

	fn declare(engine: &TestEngine) {
		engine.admin("CREATE NAMESPACE chaos");
		engine.admin("CREATE DICTIONARY chaos::syms FOR utf8 AS uint16");
	}

	fn encoded(dictionary_id: DictionaryId, entry: &DictionaryEntryId) -> (RowLayout, Vec<Row>) {
		let at = Value::DateTime(DateTime::from_millis(1_000_000));
		let columns = [
			("sym", ValueType::dictionary_id_bare(ValueType::Utf8), entry.to_value(TypeRef::UTF8)),
			(SystemColumn::RowNumbers.name(), ValueType::Uint64, Value::Uint64(1)),
			(SystemColumn::CreatedAt.name(), ValueType::DateTime, at.clone()),
			(SystemColumn::UpdatedAt.name(), ValueType::DateTime, at.clone()),
			(SystemColumn::Time.name(), ValueType::DateTime, at),
		]
		.into_iter()
		.map(|(name, value_type, value)| {
			let (mut field_type, values): (FieldType, Vec<Value>) = typed_column(
				Some(TypeSpec::bare(value_type)),
				vec![value],
				&|| Fragment::internal("none"),
				|row, expected, found| {
					panic!("{name} row {row} holds a {found} value, the column is {expected}")
				},
			)
			.unwrap();
			if name == "sym" {
				field_type.dictionary_id = Some(dictionary_id);
			}
			(name.to_string(), field_type, values)
		})
		.collect();
		typed_rows(columns).expect("the row forms rows")
	}

	#[test]
	fn every_source_hands_over_both_halves_of_an_update_as_given() {
		for kind in ["series", "table", "view", "ringbuffer"] {
			let mut harness = Harness::with_engine(|engine, _| {
				declare(engine);
				match kind {
					"series" => Op::Series(
						SourceOperator::from_columns(SOURCE, &[], RowFamily::Series).unwrap(),
					),
					"table" => Op::Table(
						SourceOperator::from_columns(
							SOURCE,
							&table().columns,
							RowFamily::Table,
						)
						.unwrap(),
					),
					"view" => Op::View(
						SourceOperator::from_columns(
							SOURCE,
							series_view().columns(),
							RowFamily::Series,
						)
						.unwrap(),
					),
					_ => Op::Ring(
						SourceOperator::from_columns(
							SOURCE,
							&ringbuffer().columns,
							RowFamily::RingBuffer,
						)
						.unwrap(),
					),
				}
			})
			.with_dictionaries();

			let catalog = harness.engine().inner().catalog().clone();
			let namespace = catalog
				.cache()
				.find_namespace_by_name_at("chaos", CommitVersion(u64::MAX))
				.expect("namespace");
			let dictionary = catalog
				.cache()
				.find_dictionary_by_name_at(namespace.id(), "syms", CommitVersion(u64::MAX))
				.expect("dictionary");
			let registry = harness.dictionary_registry();
			let intern = |symbol: &str| {
				registry.intern_batch(&dictionary, &[Value::Utf8(symbol.to_string())])
					.expect("intern")
					.remove(0)
					.id
			};

			let before = intern(BEFORE);
			let after = intern(AFTER);
			let (layout, pre_rows) = encoded(dictionary.id, &before);
			let (_, post_rows) = encoded(dictionary.id, &after);
			let out = harness
				.apply(Change::from_flow(
					SOURCE,
					ChangeVersion::from(CommitVersion(1)),
					vec![Diff::update(pre_rows, post_rows)],
					DateTime::default(),
				))
				.expect("the update applies");

			let (pre, post) = super::sole_update(&layout, &out, kind);
			assert_eq!(
				pre,
				vec![before.to_value(TypeRef::UTF8)],
				"{kind}: the retracted half must carry the id it was given, not one rebuilt from the post"
			);
			assert_eq!(post, vec![after.to_value(TypeRef::UTF8)], "{kind}: and so must the published half");
		}
	}

	#[test]
	fn every_source_hands_over_the_row_it_removes_as_given() {
		for kind in ["series", "table", "view", "ringbuffer"] {
			let mut harness = Harness::with_engine(|engine, _| {
				declare(engine);
				match kind {
					"series" => Op::Series(
						SourceOperator::from_columns(SOURCE, &[], RowFamily::Series).unwrap(),
					),
					"table" => Op::Table(
						SourceOperator::from_columns(
							SOURCE,
							&table().columns,
							RowFamily::Table,
						)
						.unwrap(),
					),
					"view" => Op::View(
						SourceOperator::from_columns(
							SOURCE,
							series_view().columns(),
							RowFamily::Series,
						)
						.unwrap(),
					),
					_ => Op::Ring(
						SourceOperator::from_columns(
							SOURCE,
							&ringbuffer().columns,
							RowFamily::RingBuffer,
						)
						.unwrap(),
					),
				}
			})
			.with_dictionaries();

			let catalog = harness.engine().inner().catalog().clone();
			let namespace = catalog
				.cache()
				.find_namespace_by_name_at("chaos", CommitVersion(u64::MAX))
				.expect("namespace");
			let dictionary = catalog
				.cache()
				.find_dictionary_by_name_at(namespace.id(), "syms", CommitVersion(u64::MAX))
				.expect("dictionary");
			let entry = harness
				.dictionary_registry()
				.intern_batch(&dictionary, &[Value::Utf8(BEFORE.to_string())])
				.expect("intern")
				.remove(0)
				.id;

			let (layout, rows) = encoded(dictionary.id, &entry);
			let out = harness
				.apply(Change::from_flow(
					SOURCE,
					ChangeVersion::from(CommitVersion(1)),
					vec![Diff::remove(rows)],
					DateTime::default(),
				))
				.expect("the remove applies");

			let removed = out.diffs.iter().find_map(|diff| diff.pre()).expect("a remove carries a pre");
			assert_eq!(
				values(&layout, removed),
				vec![entry.to_value(TypeRef::UTF8)],
				"{kind}: a removal must name the row it was given, since a consumer retracts from it verbatim"
			);
		}
	}

	enum Op {
		Series(SourceOperator),
		Table(SourceOperator),
		View(SourceOperator),
		Ring(SourceOperator),
	}

	impl HostOperator for Op {
		fn id(&self) -> OperatorId {
			SOURCE
		}

		fn capabilities(&self) -> &[reifydb_core::interface::flow::OperatorCapability] {
			match self {
				Op::Series(o) => HostOperator::capabilities(o),
				Op::Table(o) => HostOperator::capabilities(o),
				Op::View(o) => HostOperator::capabilities(o),
				Op::Ring(o) => HostOperator::capabilities(o),
			}
		}

		fn apply(&mut self, host: &mut dyn HostContext, change: Change) -> Result<OperatorOutput, ValueError> {
			match self {
				Op::Series(o) => o.apply(host, change),
				Op::Table(o) => o.apply(host, change),
				Op::View(o) => o.apply(host, change),
				Op::Ring(o) => o.apply(host, change),
			}
		}

		fn output_layout(&self) -> Result<Option<RowLayout>, ValueError> {
			Ok(None)
		}
	}
}
