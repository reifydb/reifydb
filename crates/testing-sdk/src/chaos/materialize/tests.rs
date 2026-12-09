// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	layout::RowLayout,
	shape::RowShapeField,
	view::{Row as FlowRow, RowBase},
};
use reifydb_core::{
	common::{ChangeVersion, CommitVersion},
	interface::{
		catalog::object::ObjectId,
		change::{Change, ChangeOrigin, Diff, Diffs},
	},
};
use reifydb_value::value::{
	Value, date::Date, datetime::DateTime, duration::Duration, row_number::RowNumber, time::Time,
	value_type::ValueType,
};

use super::*;
use crate::builders::{TestOperatorRowBuilder, row_layout};

fn fields() -> Vec<RowShapeField> {
	vec![
		RowShapeField::unconstrained("k", ValueType::Uint64),
		RowShapeField::unconstrained("v", ValueType::Float64),
	]
}

fn build_row(rn: u64, k: u64, v: f64) -> Row {
	TestOperatorRowBuilder::new(RowNumber(rn))
		.with_fields(fields())
		.with_values(vec![Value::uint64(k), Value::float64(v)])
		.build()
}

fn decoded(row: &Row) -> Vec<FlowRow> {
	vec![FlowRow::new(
		vec![RowBase::new(row.encoded.clone(), row.shape.clone(), row.number)].into(),
		vec![Value::Uint64(row.number.0)].into(),
	)]
}

fn history_layout(history: &[Change]) -> Option<RowLayout> {
	history.iter()
		.flat_map(|change| change.diffs.iter())
		.flat_map(|diff| diff.pre().into_iter().chain(diff.post()))
		.flat_map(|rows| rows.iter())
		.find_map(|row| row.bases().first().map(|base| row_layout(base.shape()).unwrap()))
}

fn change(diffs: Vec<Diff>) -> Change {
	Change {
		origin: ChangeOrigin::Object(ObjectId::table(1)),
		diffs: Diffs::from_iter(diffs),
		version: ChangeVersion::from(CommitVersion(1)),
		changed_at: DateTime::default(),
	}
}

#[test]
fn insert_then_update_yields_post_state() {
	let history = vec![
		change(vec![Diff::insert(decoded(&build_row(1, 7, 1.0)))]),
		change(vec![Diff::update(decoded(&build_row(1, 7, 1.0)), decoded(&build_row(1, 7, 2.5)))]),
	];
	let table = materialize_history(&history, history_layout(&history).as_ref(), &["k".to_string()]);
	assert_eq!(table.len(), 1);
	let row = table.get(&OutputKey::new(vec![Value::uint64(7u64)])).unwrap();
	assert_eq!(row.get("v"), Some(&Value::float64(2.5_f64)));
}

#[test]
fn remove_drops_row_by_output_key() {
	let history = vec![
		change(vec![Diff::insert(decoded(&build_row(1, 7, 1.0)))]),
		change(vec![Diff::insert(decoded(&build_row(2, 8, 9.0)))]),
		change(vec![Diff::remove(decoded(&build_row(1, 7, 1.0)))]),
	];
	let table = materialize_history(&history, history_layout(&history).as_ref(), &["k".to_string()]);
	assert_eq!(table.len(), 1);
	assert!(table.get(&OutputKey::new(vec![Value::uint64(7u64)])).is_none());
	assert!(table.get(&OutputKey::new(vec![Value::uint64(8u64)])).is_some());
}

#[test]
fn many_inserts_with_collisions_keep_latest() {
	let history = vec![change(vec![
		Diff::insert(decoded(&build_row(1, 5, 10.0))),
		Diff::insert(decoded(&build_row(2, 5, 20.0))),
		Diff::insert(decoded(&build_row(3, 5, 30.0))),
	])];
	let table = materialize_history(&history, history_layout(&history).as_ref(), &["k".to_string()]);
	assert_eq!(table.len(), 1);
	let row = table.get(&OutputKey::new(vec![Value::uint64(5u64)])).unwrap();
	assert_eq!(row.get("v"), Some(&Value::float64(30.0_f64)));
}

#[test]
fn empty_history_yields_empty_table() {
	let table = materialize_history(&[], None, &["k".to_string()]);
	assert!(table.is_empty());
}

#[test]
fn multi_column_output_key() {
	let s = vec![
		RowShapeField::unconstrained("base", ValueType::Uint64),
		RowShapeField::unconstrained("quote", ValueType::Uint64),
		RowShapeField::unconstrained("v", ValueType::Float64),
	];
	fn r(s: &[RowShapeField], rn: u64, base: u64, quote: u64, v: f64) -> Row {
		TestOperatorRowBuilder::new(RowNumber(rn))
			.with_fields(s.to_vec())
			.with_values(vec![Value::uint64(base), Value::uint64(quote), Value::float64(v)])
			.build()
	}
	let history = vec![change(vec![
		Diff::insert(decoded(&r(&s, 1, 1, 100, 1.0))),
		Diff::insert(decoded(&r(&s, 2, 1, 200, 2.0))),
		Diff::insert(decoded(&r(&s, 3, 2, 100, 3.0))),
	])];
	let table = materialize_history(
		&history,
		history_layout(&history).as_ref(),
		&["base".to_string(), "quote".to_string()],
	);
	assert_eq!(table.len(), 3);
	assert!(table.get(&OutputKey::new(vec![Value::uint64(1u64), Value::uint64(100u64)])).is_some());
	assert!(table.get(&OutputKey::new(vec![Value::uint64(1u64), Value::uint64(200u64)])).is_some());
	assert!(table.get(&OutputKey::new(vec![Value::uint64(2u64), Value::uint64(100u64)])).is_some());
}

#[test]
fn materialize_batches_inserts_updates_removes() {
	let s = fields();
	let row1 = build_row(1, 7, 1.0);
	let row2 = build_row(1, 7, 2.5);
	let events = vec![
		ChaosEvent::Insert {
			row_number: RowNumber(1),
			row: row1.clone(),
		},
		ChaosEvent::Update {
			row_number: RowNumber(1),
			pre: row1.clone(),
			post: row2.clone(),
		},
	];
	let batches = vec![ChaosBatch::new(events.clone())];
	let table = materialize_batches(&batches, &["k".to_string()]);
	assert_eq!(table.len(), 1);
	let row = table.get(&OutputKey::new(vec![Value::uint64(7u64)])).unwrap();
	assert_eq!(row.get("v"), Some(&Value::float64(2.5_f64)));

	let mut events_with_remove = events;
	events_with_remove.push(ChaosEvent::Remove {
		row_number: RowNumber(1),
		row: row2,
	});
	let batches = vec![ChaosBatch::new(events_with_remove)];
	let table = materialize_batches(&batches, &["k".to_string()]);
	assert!(table.is_empty());

	let _ = s;
}

#[test]
fn datetime_and_duration_columns_survive_materialization() {
	let s = vec![
		RowShapeField::unconstrained("window_start", ValueType::DateTime),
		RowShapeField::unconstrained("window_duration", ValueType::Duration),
		RowShapeField::unconstrained("v", ValueType::Float64),
	];
	let window_start = DateTime::from_epoch_secs(1_700_000_000).unwrap();
	let window_duration = Duration::from_seconds(60).unwrap();
	let row = TestOperatorRowBuilder::new(RowNumber(1))
		.with_fields(s.clone())
		.with_values(vec![
			Value::datetime(window_start),
			Value::duration(window_duration),
			Value::float64(1.5_f64),
		])
		.build();
	let events = vec![ChaosEvent::Insert {
		row_number: RowNumber(1),
		row,
	}];
	let batches = vec![ChaosBatch::new(events)];

	let table = materialize_batches(&batches, &["window_start".to_string()]);
	assert_eq!(table.len(), 1);
	let stored = table
		.get(&OutputKey::new(vec![Value::datetime(window_start)]))
		.expect("DateTime output key must locate the row; a nulled window_start would miss it");
	assert_eq!(stored.get("window_start"), Some(&Value::datetime(window_start)));
	assert_eq!(stored.get("window_duration"), Some(&Value::duration(window_duration)));
	assert_eq!(stored.get("v"), Some(&Value::float64(1.5_f64)));
}

#[test]
fn date_and_time_columns_survive_materialization() {
	let s = vec![
		RowShapeField::unconstrained("window_date", ValueType::Date),
		RowShapeField::unconstrained("window_time", ValueType::Time),
		RowShapeField::unconstrained("v", ValueType::Float64),
	];
	let window_date = Date::new(2024, 3, 15).unwrap();
	let window_time = Time::new(14, 30, 45, 0).unwrap();
	let row = TestOperatorRowBuilder::new(RowNumber(1))
		.with_fields(s.clone())
		.with_values(vec![Value::date(window_date), Value::time(window_time), Value::float64(1.5_f64)])
		.build();
	let events = vec![ChaosEvent::Insert {
		row_number: RowNumber(1),
		row,
	}];
	let batches = vec![ChaosBatch::new(events)];
	let table = materialize_batches(&batches, &["window_date".to_string()]);
	assert_eq!(table.len(), 1);
	let stored = table
		.get(&OutputKey::new(vec![Value::date(window_date)]))
		.expect("Date output key must locate the row; a nulled window_date would miss it");
	assert_eq!(stored.get("window_date"), Some(&Value::date(window_date)));
	assert_eq!(stored.get("window_time"), Some(&Value::time(window_time)));
	assert_eq!(stored.get("v"), Some(&Value::float64(1.5_f64)));
	let _ = s;
}
