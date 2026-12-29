// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;

#[test]
fn an_unknown_system_virtual_table_reports_an_error_naming_it() {
	let t = TestEngine::new();

	let err = t.query_err("from system::version");

	assert!(err.contains("CA_023"), "an unknown virtual table must report CA_023, got: {err}");
	assert!(err.contains("system::version"), "the diagnostic must name the table that was not found, got: {err}");
}

#[test]
fn an_unknown_virtual_table_leaves_the_engine_able_to_serve_the_next_statement() {
	// The defect was not that the statement failed, it was that the process died with it. A second
	// statement on the same engine has to still run.
	let t = TestEngine::new();

	let _ = t.query_err("from system::version");

	let result_sets = t.query("MAP { value: 1 }");
	assert_eq!(result_sets.len(), 1, "the engine must still answer after an unknown virtual table");
}

#[test]
fn the_virtual_tables_that_exist_still_resolve() {
	let t = TestEngine::new();

	for rql in ["from system::versions", "from system::tables", "from system::namespaces"] {
		let result_sets = t.query(rql);
		assert_eq!(result_sets.len(), 1, "`{rql}` must still resolve to a virtual table");
	}
}
