// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_value::{error::Diagnostic, params::Params};

fn error(t: &TestEngine, rql: &str) -> Box<Diagnostic> {
	let r = t.inner().admin_as(TestEngine::identity(), rql, Params::None);
	r.error.unwrap_or_else(|| panic!("{rql} must be an error, got {:?}", r.result_sets)).0
}

#[test]
fn a_dictionary_id_that_is_not_an_unsigned_integer_is_refused_at_creation() {
	// The first insert cannot build an id of such a type, so accepting the dictionary would only move the failure.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE s");

	for id_type in ["int8", "int32", "int64", "int128", "utf8", "float64", "bool", "uuid4"] {
		let diagnostic = error(&t, &format!("CREATE DICTIONARY s::d FOR utf8 AS {id_type}"));
		assert_eq!(diagnostic.code, "CA_150", "{id_type}: {diagnostic:?}");
		assert_eq!(diagnostic.fragment.text(), id_type, "{diagnostic:?}");
	}
	assert_eq!(TestEngine::row_count(&t.query("FROM system::dictionaries")), 0);
}

#[test]
fn every_unsigned_integer_id_type_takes_an_insert() {
	// The refusal must not reach a type the ids can be built from.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE s");

	for id_type in ["uint8", "uint16", "uint32", "uint64", "uint128"] {
		t.admin(&format!("CREATE DICTIONARY s::d_{id_type} FOR utf8 AS {id_type}"));
		t.command(&format!("INSERT s::d_{id_type} [{{ value: 'a' }}]"));
		assert_eq!(TestEngine::row_count(&t.query(&format!("FROM s::d_{id_type}"))), 1, "{id_type}");
	}
}
