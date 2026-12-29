// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_testing::engine::TestEngine;
use reifydb_value::{error::Diagnostic, params::Params};

const TABLE: &str = "CREATE TABLE s::x { id: int32, c: COLUMN }";
const RINGBUFFER: &str = "CREATE RINGBUFFER s::x { id: int32, c: COLUMN } WITH { capacity: 4 }";
const QUEUE: &str = "CREATE QUEUE s::x { id: int32, c: COLUMN } WITH { fifo: {} }";
const SERIES: &str = "CREATE SERIES s::x { ts: datetime, c: COLUMN } WITH { key: ts }";
const DEFERRED_VIEW: &str =
	"CREATE DEFERRED VIEW s::x { id: int32, c: COLUMN } AS { FROM s::src MAP { id, c: plain } }";
const TRANSACTIONAL_VIEW: &str =
	"CREATE TRANSACTIONAL VIEW s::x { id: int32, c: COLUMN } AS { FROM s::src MAP { id, c: plain } }";
const QUEUE_VIEW: &str = "CREATE DEFERRED QUEUE VIEW s::x { id: int32, c: COLUMN } WITH { fifo: {} } AS { FROM s::src MAP { id, c: plain } }";

const STORED: [&str; 4] = [TABLE, RINGBUFFER, QUEUE, SERIES];
const VIEWS: [&str; 3] = [DEFERRED_VIEW, TRANSACTIONAL_VIEW, QUEUE_VIEW];
const ALL: [&str; 7] = [TABLE, RINGBUFFER, QUEUE, SERIES, DEFERRED_VIEW, TRANSACTIONAL_VIEW, QUEUE_VIEW];

fn create(owner: &str, column: &str) -> Result<TestEngine, Box<Diagnostic>> {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE s");
	t.admin("CREATE NAMESPACE other");
	t.admin("CREATE DICTIONARY s::words FOR utf8 AS uint16");
	t.admin("CREATE DICTIONARY other::far FOR utf8 AS uint32");
	t.admin("CREATE TABLE s::src { id: int32, plain: utf8 }");
	let rql = owner.replace("COLUMN", column);
	let result = t.inner().admin_as(TestEngine::identity(), &rql, Params::None);
	match result.error {
		Some(error) => Err(error.0),
		None => Ok(t),
	}
}

fn stored_column(owner: &str, column: &str) -> (String, Option<u64>) {
	let t = create(owner, column).unwrap_or_else(|error| panic!("{owner} with {column} must work: {error:?}"));
	let result_sets = t.query("FROM system::columns FILTER { name == 'c' }");
	let mut stored: Vec<(String, Option<u64>)> = result_sets
		.iter()
		.flat_map(|result_set| result_set.rows())
		.map(|row| {
			let ty = row.get::<String>("type").unwrap().unwrap();
			(ty, row.get::<u64>("dictionary_id").unwrap())
		})
		.collect();
	stored.dedup();
	assert_eq!(stored.len(), 1, "a queue view must store the same column in the view and in its queue: {stored:?}");
	stored.remove(0)
}

fn assert_refused(owner: &str, column: &str, code: &str, message: &str, fragment: &str) {
	let Err(error) = create(owner, column) else {
		panic!("{owner} with {column} must be refused");
	};
	let found = (error.code.as_str(), error.message.as_str(), error.fragment.text());
	assert_eq!(found, (code, message, fragment), "{owner} with {column}");
}

#[test]
fn a_dictionary_is_stored_the_same_way_for_every_owner() {
	// Exact values, because an id or an optional lost in the shared code is lost for every owner at once.
	for (column, ty, id) in [
		("utf8 with { dictionary: words }", "Utf8 dictionary 16385 Uint16", 16385),
		("utf8 with { dictionary: other::far }", "Utf8 dictionary 16386 Uint32", 16386),
		("Option(utf8) with { dictionary: words }", "Option(Utf8) dictionary 16385 Uint16", 16385),
	] {
		for owner in ALL {
			assert_eq!(stored_column(owner, column), (ty.to_string(), Some(id)), "{owner} with {column}");
		}
	}
}

#[test]
fn a_name_without_a_namespace_is_never_searched_outside_the_owner() {
	// The dictionary exists in another namespace, so finding it here would bind the wrong one.
	for owner in ALL {
		let column = "utf8 with { dictionary: far }";
		assert_refused(owner, column, "CA_007", "dictionary `s::far` not found", "far");
	}
}

#[test]
fn a_dictionary_in_a_missing_namespace_blames_the_namespace() {
	// Blaming the dictionary would send the user to create it, and that fails for the same reason.
	for owner in ALL {
		for path in ["nowhere", "nowhere::deep"] {
			let column = format!("utf8 with {{ dictionary: {path}::words }}");
			assert_refused(owner, &column, "CA_002", &format!("namespace `{path}` not found"), path);
		}
	}
}

#[test]
fn an_owner_in_a_missing_namespace_blames_the_namespace() {
	// The dictionary is searched beside its owner, so the missing namespace must never be reported as a dictionary.
	for owner in ALL {
		let owner = owner.replace("s::x", "ghost::x");
		let message = "namespace `ghost` not found";
		assert_refused(&owner, "utf8 with { dictionary: words }", "CA_002", message, "ghost");
	}
}

#[test]
fn a_dictionary_of_another_type_is_refused() {
	// Without this check the column would store ids of values it can never hold.
	let message = "column `c` type `Int32` does not match dictionary `words` value type `Utf8`";
	for owner in ALL {
		assert_refused(owner, "int32 with { dictionary: words }", "CA_008", message, "c");
	}
}

#[test]
fn a_decimal_column_never_takes_a_dictionary() {
	// The decimal check must come before the type check, otherwise the error hides the real reason.
	let message = "column `c` of type `Decimal(10, 2)` cannot use a dictionary";
	for owner in ALL {
		assert_refused(owner, "decimal(10, 2) with { dictionary: words }", "CA_106", message, "c");
	}
}

#[test]
fn a_default_is_refused() {
	// Accepting it would promise a value that is never written.
	for owner in STORED {
		let message = "Column defaults are not supported";
		assert_refused(owner, "utf8 with { default: 5 }", "AST_011", message, "5");
	}
}

#[test]
fn an_unknown_saturation_is_refused() {
	// A typo must never turn into the standard behaviour without a word.
	for owner in STORED {
		let message = "Unknown saturation strategy: bogus";
		assert_refused(owner, "utf8 with { saturation: bogus }", "AST_011", message, "bogus");
	}
}

#[test]
fn auto_increment_is_kept_except_on_a_series() {
	// A lost flag would leave the column empty on insert; a series has no row counter to fill it.
	for owner in [TABLE, RINGBUFFER, QUEUE] {
		let t = create(owner, "int32 with { auto_increment }").unwrap();
		let result_sets = t.query("FROM system::columns FILTER { name == 'c' }");
		let row = result_sets[0].rows().next().unwrap();
		assert_eq!(row.get::<bool>("auto_increment").unwrap(), Some(true), "{owner}");
	}
	let message = "auto_increment is not supported on series columns";
	assert_refused(SERIES, "int32 with { auto_increment }", "AST_005", message, "c");
}

#[test]
fn a_view_never_accepts_a_setting_it_does_not_use() {
	// A view has no use for these settings, so accepting one would promise something that never happens.
	for owner in VIEWS {
		for column in [
			"int32 with { auto_increment }",
			"utf8 with { saturation: error }",
			"utf8 with { saturation: bogus }",
			"utf8 with { default: 5 }",
			"utf8 with { dictionary: words, saturation: error }",
		] {
			let message = "only a dictionary is supported on view columns";
			assert_refused(owner, column, "AST_011", message, "c");
		}
	}
}

#[test]
fn a_saturation_is_stored() {
	// A lost setting would silently write the standard result instead of the chosen one.
	for owner in STORED {
		let t = create(owner, "int8 with { saturation: none }").unwrap();
		let result_sets = t.query("FROM system::column::properties");
		let values: Vec<String> = result_sets
			.iter()
			.flat_map(|result_set| result_set.rows())
			.map(|row| row.get::<String>("value").unwrap().unwrap())
			.collect();
		assert_eq!(values, vec!["none"], "{owner}");
	}
}
