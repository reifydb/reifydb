// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_testing::{engine::TestEngine, flow::rows::typed_columns};
use reifydb_value::value::value_type::field::FieldType;

const LOOP: &str = "LET $i = 0; WHILE $i < 100 { IF $i >= 1 { BREAK }; $i = $i + 1 };";

const SL: &str = "UDF sl ($x) { RETURN $x * 2 + 1 }; ";

fn engine() -> TestEngine {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE test");
	t.admin("CREATE TABLE test::t { id: int32, a: int32 }");
	t.command("INSERT test::t [{ id: 1, a: 3 }, { id: 2, a: 7 }, { id: 3, a: 12 }]");
	t
}

fn column(t: &TestEngine, udfs: &str, call: &str) -> (FieldType, Vec<String>) {
	let result_sets: Vec<ResultSet> =
		t.query(&format!("{udfs}FROM test::t | sort {{ id: ASC }} | map {{ v: {call} }}"));
	assert_eq!(result_sets.len(), 1, "expected exactly one result set, got {}", result_sets.len());
	let (_, value_type, values) = typed_columns(&result_sets[0].layout, &result_sets[0].rows)
		.into_iter()
		.find(|(column, _, _)| column == "v")
		.expect("column v");
	(value_type, values.iter().map(|value| value.to_string()).collect())
}

fn inlined_and_on_the_vm(t: &TestEngine, name: &str, body: &str, before: &str) -> [(FieldType, Vec<String>); 2] {
	let inlined = format!("{before}UDF {name} ($x) {{ {body} }}; ");
	let on_the_vm = format!("{before}UDF {name} ($x) {{ {LOOP} {body} }}; ");
	[column(t, &inlined, &format!("{name}(a)")), column(t, &on_the_vm, &format!("{name}(a)"))]
}

fn texts(values: &[&str]) -> Vec<String> {
	values.iter().map(|value| value.to_string()).collect()
}

#[test]
fn an_inlinable_udf_gives_the_same_column_inlined_and_on_the_vm() {
	// The splice must compute exactly what the VM computes per row, otherwise the result depends on the body shape.
	let t = engine();
	let cases = [
		("straight", "RETURN $x * 2 + 1", "", ["7", "15", "25"]),
		("bound_once", "LET $y = $x + 3; RETURN $y * $y", "", ["36", "100", "225"]),
		("both_arms", "IF $x > 5 { RETURN $x - 5 } ELSE { RETURN $x - $x }", "", ["0", "2", "7"]),
		("calls", "RETURN math::abs($x - 10) + sl($x)", SL, ["14", "18", "27"]),
	];

	for (name, body, before, expected) in cases {
		let [inlined, on_the_vm] = inlined_and_on_the_vm(&t, name, body, before);

		assert_eq!(inlined, on_the_vm, "{name}: (inlined, on the vm)");
		assert_eq!(inlined.1, texts(&expected), "{name}: values per row");
	}
}

#[test]
fn a_udf_with_a_loop_runs_per_row_and_gives_its_column() {
	// A loop has no single expression form, so a splice or a wrong loop type would drift from the VM per row.
	let t = engine();
	let looped =
		"UDF looped ($x) { LET $s = 0; LET $j = 0; WHILE $j < $x { $s = $s + $j; $j = $j + 1 }; RETURN $s }; ";

	let (_, values) = column(&t, looped, "looped(a)");

	assert_eq!(values, texts(&["3", "21", "66"]), "sum of 0..a per row");
}

#[test]
fn a_udf_with_a_reassigned_variable_runs_per_row_and_gives_its_column() {
	// A reassignment has no single expression form, so a splice that kept the first binding would return x + 1.
	let t = engine();
	let reassigned = "UDF reassigned ($x) { LET $y = $x; $y = $y * 10; RETURN $y + 1 }; ";

	let (_, values) = column(&t, reassigned, "reassigned(a)");

	assert_eq!(values, texts(&["31", "71", "121"]), "the reassignment must be seen by the return");
}
