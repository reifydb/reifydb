// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

fn key(values: Vec<Value>) -> OutputKey {
	OutputKey::new(values)
}

fn row(pairs: &[(&str, Value)]) -> MaterializedRow {
	MaterializedRow::from_pairs(pairs.iter().map(|(k, v)| (k.to_string(), v.clone())))
}

#[test]
fn empty_tables_match() {
	let result = compare(&MaterializedView::empty(), &MaterializedView::empty(), &Tolerances::new());
	assert!(result.is_match());
}

#[test]
fn a_collapsed_key_on_either_side_breaks_the_match_and_is_named_in_the_report() {
	let populated = || {
		let mut view = MaterializedView::empty();
		view.insert(key(vec![Value::uint64(1u64)]), row(&[("v", Value::float64(1.0_f64))]));
		view
	};

	let mut oracle = populated();
	oracle.incoherent.push("two published rows share the key OutputKey([Uint64(7)])".to_string());
	let result = compare(&populated(), &oracle, &Tolerances::new());
	assert!(result.is_match(), "the values themselves agree, which is what makes the collapse invisible");
	assert!(!result.is_coherent(), "an incoherent model must not pass the coherence check");
	let report = result.format_failure(&[], 5);
	assert!(report.contains("the MODEL's own view"), "the report must blame the model: {report}");

	let mut operator = populated();
	operator.incoherent.push("two published rows share the key OutputKey([Uint64(7)])".to_string());
	let result = compare(&operator, &populated(), &Tolerances::new());
	assert!(result.is_match(), "the values agree on this side too");
	assert!(!result.is_coherent(), "an incoherent operator view must not pass the coherence check");
	let report = result.format_failure(&[], 5);
	assert!(report.contains("the operator's published view"), "the report must blame the operator: {report}");
}

#[test]
fn identical_tables_match() {
	let mut t1 = MaterializedView::empty();
	t1.insert(key(vec![Value::uint64(1u64)]), row(&[("v", Value::float64(1.0_f64)), ("k", Value::uint64(1u64))]));
	let mut t2 = MaterializedView::empty();
	t2.insert(key(vec![Value::uint64(1u64)]), row(&[("v", Value::float64(1.0_f64)), ("k", Value::uint64(1u64))]));
	assert!(compare(&t1, &t2, &Tolerances::new()).is_match());
}

#[test]
fn missing_in_operator_is_only_in_oracle() {
	let mut oracle = MaterializedView::empty();
	oracle.insert(key(vec![Value::uint64(1u64)]), row(&[("v", Value::float64(1.0_f64))]));
	let result = compare(&MaterializedView::empty(), &oracle, &Tolerances::new());
	assert!(!result.is_match());
	assert_eq!(result.only_in_oracle.len(), 1);
	assert_eq!(result.only_in_operator.len(), 0);
	assert_eq!(result.divergent.len(), 0);
}

#[test]
fn missing_in_oracle_is_only_in_operator() {
	let mut op = MaterializedView::empty();
	op.insert(key(vec![Value::uint64(1u64)]), row(&[("v", Value::float64(1.0_f64))]));
	let result = compare(&op, &MaterializedView::empty(), &Tolerances::new());
	assert_eq!(result.only_in_oracle.len(), 0);
	assert_eq!(result.only_in_operator.len(), 1);
}

#[test]
fn float_diff_under_tolerance_is_match() {
	let mut o = MaterializedView::empty();
	o.insert(key(vec![Value::uint64(1u64)]), row(&[("v", Value::float64(1.0_f64))]));
	let mut p = MaterializedView::empty();
	p.insert(key(vec![Value::uint64(1u64)]), row(&[("v", Value::float64(1.0_f64 + 1e-12))]));
	let strict = compare(&p, &o, &Tolerances::new());
	assert!(!strict.is_match());
	let lenient = compare(&p, &o, &Tolerances::new().with("v", 1e-9));
	assert!(lenient.is_match(), "{:?}", lenient);
}

#[test]
fn float_diff_above_tolerance_is_divergence() {
	let mut o = MaterializedView::empty();
	o.insert(key(vec![Value::uint64(1u64)]), row(&[("v", Value::float64(1.0_f64))]));
	let mut p = MaterializedView::empty();
	p.insert(key(vec![Value::uint64(1u64)]), row(&[("v", Value::float64(2.0_f64))]));
	let result = compare(&p, &o, &Tolerances::new().with("v", 1e-9));
	assert!(!result.is_match());
	assert_eq!(result.divergent.len(), 1);
	assert_eq!(result.divergent[0].column_diffs.len(), 1);
	assert_eq!(result.divergent[0].column_diffs[0].column, "v");
}

#[test]
fn integer_columns_are_always_exact() {
	let mut o = MaterializedView::empty();
	o.insert(key(vec![Value::uint64(1u64)]), row(&[("count", Value::uint64(5u64))]));
	let mut p = MaterializedView::empty();
	p.insert(key(vec![Value::uint64(1u64)]), row(&[("count", Value::uint64(6u64))]));

	let result = compare(&p, &o, &Tolerances::new().with("count", 1.0));
	assert!(!result.is_match());
}

#[test]
fn missing_column_on_one_side_is_a_divergence() {
	let mut o = MaterializedView::empty();
	o.insert(
		key(vec![Value::uint64(1u64)]),
		row(&[("a", Value::float64(1.0_f64)), ("b", Value::float64(2.0_f64))]),
	);
	let mut p = MaterializedView::empty();
	p.insert(key(vec![Value::uint64(1u64)]), row(&[("a", Value::float64(1.0_f64))]));
	let result = compare(&p, &o, &Tolerances::new());
	assert_eq!(result.divergent.len(), 1);
	let cd = &result.divergent[0].column_diffs[0];
	assert_eq!(cd.column, "b");
	assert!(cd.operator_value.is_none());
}

#[test]
fn format_failure_includes_seed_and_diffs() {
	let mut o = MaterializedView::empty();
	o.insert(key(vec![Value::uint64(1u64)]), row(&[("v", Value::float64(1.0_f64))]));
	let mut p = MaterializedView::empty();
	p.insert(key(vec![Value::uint64(1u64)]), row(&[("v", Value::float64(2.0_f64))]));
	let result = compare(&p, &o, &Tolerances::new().with("v", 1e-9));
	let report = result.format_failure(&["seed: 12345".to_string()], 5);
	assert!(report.contains("seed: 12345"));
	assert!(report.contains("divergent:         1"));
	assert!(report.contains("oracle"));
	assert!(report.contains("operator"));
	assert!(report.contains("| v "), "missing v row in table: {report}");
}

#[test]
fn format_failure_table_has_5_columns_with_diff_and_tol() {
	let mut o = MaterializedView::empty();
	o.insert(
		key(vec![Value::utf8("TOKA"), Value::uint64(0u64)]),
		row(&[("base_volume", Value::float64(100.0_f64)), ("data_points", Value::uint32(10u32))]),
	);
	let mut p = MaterializedView::empty();
	p.insert(
		key(vec![Value::utf8("TOKA"), Value::uint64(0u64)]),
		row(&[("base_volume", Value::float64(101.5_f64)), ("data_points", Value::uint32(11u32))]),
	);
	let result = compare(&p, &o, &Tolerances::new().with("base_volume", 1e-9));
	let report = result.format_failure(&["seed: 42".to_string()], 5);

	assert!(report.contains("column"), "{report}");
	assert!(report.contains("oracle"), "{report}");
	assert!(report.contains("operator"), "{report}");
	assert!(report.contains("tol"), "{report}");
	assert!(report.contains("diff"), "{report}");

	assert!(report.contains("+1.5"), "missing +1.5 diff: {report}");
	assert!(report.contains("1e-9"), "missing 1e-9 tol: {report}");

	assert!(report.contains("+1"), "missing +1 int diff: {report}");
	assert!(report.contains("exact"), "missing exact tol: {report}");

	assert!(report.contains("TOKA, 0"), "key not stripped: {report}");
	assert!(!report.contains("Utf8(\"TOKA\")"), "Utf8 wrapper leaked: {report}");
	assert!(!report.contains("Uint64(0)"), "Uint64 wrapper leaked: {report}");

	assert!(!report.contains("Float64("), "Float64 wrapper leaked: {report}");
	assert!(!report.contains("OrderedF64"), "OrderedF64 wrapper leaked: {report}");
}

#[test]
fn format_diff_handles_absent_and_non_numeric() {
	assert_eq!(format_diff(&None, &Some(Value::float64(1.0_f64))), "--");
	assert_eq!(format_diff(&Some(Value::float64(1.0_f64)), &None), "--");
	assert_eq!(format_diff(&Some(Value::float64(10.0_f64)), &Some(Value::float64(7.5_f64))), "-2.5");
	assert_eq!(format_diff(&Some(Value::uint32(5u32)), &Some(Value::uint32(8u32))), "+3");
	assert_eq!(format_diff(&Some(Value::utf8("a")), &Some(Value::utf8("b"))), "(differs)");
}

#[test]
fn format_value_strips_type_wrappers() {
	assert_eq!(format_value(&Value::float64(1.5_f64)), "1.5");
	assert_eq!(format_value(&Value::uint64(42u64)), "42");
	assert_eq!(format_value(&Value::int64(-7_i64)), "-7");
	assert_eq!(format_value(&Value::utf8("hello")), "hello");
	assert_eq!(format_value(&Value::Bool(true)), "true");
}

#[test]
fn format_output_key_renders_comma_separated() {
	let k = OutputKey::new(vec![Value::utf8("TOKA"), Value::utf8("SOL"), Value::uint64(0u64)]);
	assert_eq!(format_output_key(&k), "TOKA, SOL, 0");
}
