// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::datetime::DateTime;

use super::*;
use crate::chaos::operator::view::{MaterializedRow, OutputKey};

fn view(rows: &[(u64, &[(&str, Value)])], columns: &[&str]) -> MaterializedView {
	let mut v = MaterializedView::empty();
	v.columns = columns.iter().map(|c| c.to_string()).collect();
	for (key, pairs) in rows {
		v.insert(
			OutputKey::new(vec![Value::Uint64(*key)]),
			MaterializedRow::from_pairs(pairs.iter().map(|(k, x)| (k.to_string(), x.clone()))),
		);
	}
	v
}

#[test]
fn a_multiset_claim_bounds_the_view_from_whichever_side_it_names() {
	let actual = view(
		&[
			(1, &[("g", Value::Int32(1)), ("total", Value::Int32(5))]),
			(2, &[("g", Value::Int32(2)), ("total", Value::Int32(9))]),
		],
		&["g", "total"],
	);
	let subset: Vec<Vec<Value>> = vec![vec![Value::Int32(1), Value::Int32(5)]];
	let superset: Vec<Vec<Value>> = vec![
		vec![Value::Int32(1), Value::Int32(5)],
		vec![Value::Int32(2), Value::Int32(9)],
		vec![Value::Int32(3), Value::Int32(1)],
	];

	assert!(subset.check(&actual, &[0, 1], &[], Bound::AtLeast).is_ok(), "a required subset must be admitted");
	assert!(subset.check(&actual, &[0, 1], &[], Bound::AtMost).is_err(), "the view holds more than this permits");
	assert!(superset.check(&actual, &[0, 1], &[], Bound::AtMost).is_ok(), "a wider permission must admit the view");
	assert!(superset.check(&actual, &[0, 1], &[], Bound::AtLeast).is_err(), "a row the view lacks must be caught");
	assert!(subset.check(&actual, &[0, 1], &[], Bound::Exactly).is_err(), "exact must reject a mere subset");
}

#[test]
fn abstaining_is_not_the_same_claim_as_naming_no_rows() {
	let actual = view(&[(1, &[("g", Value::Int32(1)), ("total", Value::Int32(5))])], &["g", "total"]);
	let abstain: Option<Vec<Vec<Value>>> = None;
	let names_nothing: Option<Vec<Vec<Value>>> = Some(vec![]);

	for bound in [Bound::AtLeast, Bound::AtMost, Bound::Exactly] {
		assert!(
			abstain.check(&actual, &[0, 1], &[], bound).is_ok(),
			"abstaining must admit any view, including under {bound:?}"
		);
	}
	assert!(
		names_nothing.check(&actual, &[0, 1], &[], Bound::AtMost).is_err(),
		"claiming an empty view must still reject a populated one"
	);
	assert!(
		Some(vec![vec![Value::Int32(1), Value::Int32(5)]]).check(&actual, &[0, 1], &[], Bound::Exactly).is_ok(),
		"a present claim must still be checked against the view"
	);
}

fn windowed(rows: &[(u64, i32, i32, i64)]) -> MaterializedView {
	let mut v = MaterializedView::empty();
	v.columns = vec!["g".to_string(), "total".to_string()];
	for (number, g, total, at) in rows {
		v.insert(
			OutputKey::new(vec![Value::Uint64(*number)]),
			MaterializedRow::from_pairs(vec![
				("g".to_string(), Value::Int32(*g)),
				("total".to_string(), Value::Int32(*total)),
			])
			.at(DateTime::from_epoch_millis(*at).ok()),
		);
	}
	v
}

#[test]
fn a_second_row_for_one_window_is_caught_even_when_the_multiset_permits_its_value() {
	let duplicate = windowed(&[(1, 1, 5, 1_000), (2, 1, 9, 1_000)]);
	let permitted: Vec<Vec<Value>> =
		vec![vec![Value::Int32(1), Value::Int32(5)], vec![Value::Int32(1), Value::Int32(9)]];

	assert!(
		permitted.check(&duplicate, &[0, 1], &[], Bound::AtMost).is_ok(),
		"precondition: the bare multiset must be satisfied, or this proves nothing about the key"
	);

	let keyed = KeyedMultiset::new(RowKey::columns(["g"]).with_time(), permitted.clone());
	let report = keyed.check(&duplicate, &[0, 1], &[], Bound::AtMost).expect_err("the key must catch it");
	assert!(report.contains("cannot tell apart"), "the failure must name the collision: {report}");

	let distinct = windowed(&[(1, 1, 5, 1_000), (2, 1, 9, 2_000)]);
	assert!(
		keyed.check(&distinct, &[0, 1], &[], Bound::AtMost).is_ok(),
		"two windows of one group are not a duplicate"
	);
}

#[test]
fn a_row_carrying_no_event_time_is_reported_rather_than_folded_onto_one_key() {
	let mut timeless = windowed(&[(1, 1, 5, 1_000)]);
	timeless.insert(
		OutputKey::new(vec![Value::Uint64(2)]),
		MaterializedRow::from_pairs(vec![
			("g".to_string(), Value::Int32(2)),
			("total".to_string(), Value::Int32(7)),
		]),
	);

	let keyed = KeyedMultiset::new(
		RowKey::columns(["g"]).with_time(),
		vec![vec![Value::Int32(1), Value::Int32(5)], vec![Value::Int32(2), Value::Int32(7)]],
	);
	let report = keyed.check(&timeless, &[0, 1], &[], Bound::AtMost).expect_err("a timeless row must be reported");
	assert!(report.contains("no event time"), "the failure must say what is missing: {report}");
}

#[test]
fn a_view_claim_rekeys_the_published_view_before_comparing_it() {
	let mut oracle = MaterializedView::empty();
	oracle.columns = vec!["g".to_string(), "total".to_string()];
	oracle.insert(
		OutputKey::new(vec![Value::Int32(1)]),
		MaterializedRow::from_pairs(vec![
			("g".to_string(), Value::Int32(1)),
			("total".to_string(), Value::Int32(5)),
		]),
	);
	let claim = ViewClaim::new(oracle, vec!["g".to_string()], Tolerances::new());

	let published = view(&[(77, &[("g", Value::Int32(1)), ("total", Value::Int32(5))])], &["g", "total"]);

	assert!(
		claim.check(&published, &[], &[], Bound::Exactly).is_ok(),
		"the same row under a different row number must still satisfy a claim keyed on g"
	);
}

#[test]
fn a_view_claim_whose_own_view_is_incoherent_blames_the_model_not_the_operator() {
	let mut oracle = MaterializedView::empty();
	oracle.columns = vec!["g".to_string(), "total".to_string()];
	oracle.insert(
		OutputKey::new(vec![Value::Int32(1)]),
		MaterializedRow::from_pairs(vec![
			("g".to_string(), Value::Int32(1)),
			("total".to_string(), Value::Int32(5)),
		]),
	);
	oracle.incoherent.push("two published rows share the key".to_string());
	let claim = ViewClaim::new(oracle, vec!["g".to_string()], Tolerances::new());

	let clean = view(&[(1, &[("g", Value::Int32(1)), ("total", Value::Int32(5))])], &["g", "total"]);
	let report = claim.check(&clean, &[], &[], Bound::Exactly).expect_err("an unsatisfiable claim must fail");

	assert!(report.contains("the claim's own view"), "the failure must name the model: {report}");
}

#[test]
fn a_view_claim_reports_only_the_side_its_bound_names() {
	let claim_row = |key: i32, total: i32| {
		(
			OutputKey::new(vec![Value::Int32(key)]),
			MaterializedRow::from_pairs(vec![
				("g".to_string(), Value::Int32(key)),
				("total".to_string(), Value::Int32(total)),
			]),
		)
	};
	let mut oracle = MaterializedView::empty();
	oracle.columns = vec!["g".to_string(), "total".to_string()];
	let (k, r) = claim_row(1, 5);
	oracle.insert(k, r);
	let claim = ViewClaim::new(oracle, vec!["g".to_string()], Tolerances::new());

	let extra = view(
		&[
			(1, &[("g", Value::Int32(1)), ("total", Value::Int32(5))]),
			(2, &[("g", Value::Int32(2)), ("total", Value::Int32(9))]),
		],
		&["g", "total"],
	);
	assert!(claim.check(&extra, &[], &[], Bound::AtLeast).is_ok(), "an extra row is not a shortfall");
	assert!(claim.check(&extra, &[], &[], Bound::AtMost).is_err(), "an extra row exceeds the permission");

	let missing = view(&[], &["g", "total"]);
	assert!(claim.check(&missing, &[], &[], Bound::AtMost).is_ok(), "an absent row is not an excess");
	assert!(claim.check(&missing, &[], &[], Bound::AtLeast).is_err(), "an absent row is a shortfall");

	let wrong = view(&[(1, &[("g", Value::Int32(1)), ("total", Value::Int32(6))])], &["g", "total"]);
	for bound in [Bound::AtLeast, Bound::AtMost, Bound::Exactly] {
		assert!(
			claim.check(&wrong, &[], &[], bound).is_err(),
			"a diverging value is not lag and must fail under {bound:?}"
		);
	}
}

#[test]
fn a_view_claim_honours_its_own_named_tolerances_not_the_workloads() {
	let mut oracle = MaterializedView::empty();
	oracle.columns = vec!["g".to_string(), "total".to_string()];
	oracle.insert(
		OutputKey::new(vec![Value::Int32(1)]),
		MaterializedRow::from_pairs(vec![
			("g".to_string(), Value::Int32(1)),
			("total".to_string(), Value::float64(1.0_f64)),
		]),
	);
	let claim = ViewClaim::new(oracle, vec!["g".to_string()], Tolerances::new().with("total", 0.5));

	let within = view(&[(1, &[("g", Value::Int32(1)), ("total", Value::float64(1.4_f64))])], &["g", "total"]);
	assert!(
		claim.check(&within, &[0, 1], &[None, None], Bound::Exactly).is_ok(),
		"a drift inside the claim's own tolerance must pass even though the workload allows none"
	);

	let beyond = view(&[(1, &[("g", Value::Int32(1)), ("total", Value::float64(1.6_f64))])], &["g", "total"]);
	assert!(
		claim.check(&beyond, &[0, 1], &[None, None], Bound::Exactly).is_err(),
		"a drift past the claim's tolerance must still fail"
	);
}
