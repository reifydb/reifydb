// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::fingerprint::{RequestFingerprint, StatementFingerprint};

use super::{request::fingerprint_request, statement::statement_fingerprints};

fn fp(query: &str) -> StatementFingerprint {
	let statements = statement_fingerprints(&Arc::from(query)).unwrap();
	assert_eq!(statements.len(), 1, "expected single statement for: {query}");
	statements[0].0
}

fn fp_request(query: &str) -> (Vec<StatementFingerprint>, RequestFingerprint) {
	let statements = statement_fingerprints(&Arc::from(query)).unwrap();
	let fps: Vec<_> = statements.iter().map(|(fingerprint, _)| *fingerprint).collect();
	let req = fingerprint_request(&fps);
	(fps, req)
}

#[test]
fn same_pattern_different_numbers() {
	assert_eq!(fp("FROM users FILTER {id == 42}"), fp("FROM users FILTER {id == 99}"),);
}

#[test]
fn same_pattern_different_strings() {
	assert_eq!(fp("FROM users FILTER {name == 'alice'}"), fp("FROM users FILTER {name == 'bob'}"),);
}

#[test]
fn same_pattern_different_in_list_values() {
	assert_eq!(fp("FROM users FILTER {id IN [1, 2, 3]}"), fp("FROM users FILTER {id IN [4, 5, 6]}"),);
}

#[test]
fn same_insert_pattern() {
	assert_eq!(fp("INSERT users [{id: 1, name: 'alice'}]"), fp("INSERT users [{id: 2, name: 'bob'}]"),);
}

#[test]
fn different_tables() {
	assert_ne!(fp("FROM users FILTER {id == 1}"), fp("FROM orders FILTER {id == 1}"),);
}

#[test]
fn different_operators() {
	assert_ne!(fp("FROM users FILTER {id == 1}"), fp("FROM users FILTER {id != 1}"),);
}

#[test]
fn different_columns() {
	assert_ne!(fp("FROM users FILTER {id == 1}"), fp("FROM users FILTER {name == 1}"),);
}

#[test]
fn different_statement_types() {
	assert_ne!(fp("FROM users FILTER {id == 1}"), fp("DELETE users FILTER {id == 1}"),);
}

#[test]
fn different_literal_types() {
	assert_ne!(fp("FROM users FILTER {x == 1}"), fp("FROM users FILTER {x == 'hello'}"),);
}

#[test]
fn request_fingerprint_single_statement() {
	let (fps, _req) = fp_request("FROM users FILTER {id == 1}");
	assert_eq!(fps.len(), 1);
}

#[test]
fn request_fingerprint_same_pattern() {
	let (_, req1) = fp_request("FROM users FILTER {id == 1}; FROM orders FILTER {id == 1}");
	let (_, req2) = fp_request("FROM users FILTER {id == 99}; FROM orders FILTER {id == 99}");
	assert_eq!(req1, req2);
}

#[test]
fn request_fingerprint_different_order() {
	let (_, req1) = fp_request("FROM users FILTER {id == 1}; FROM orders FILTER {id == 1}");
	let (_, req2) = fp_request("FROM orders FILTER {id == 1}; FROM users FILTER {id == 1}");
	assert_ne!(req1, req2);
}

#[test]
fn fingerprint_is_deterministic() {
	let a = fp("FROM users FILTER {id == 42}");
	let b = fp("FROM users FILTER {id == 42}");
	assert_eq!(a, b);
}

#[test]
fn statement_fingerprint_bytes_roundtrip() {
	let fp1 = fp("FROM users FILTER {id == 1}");
	let bytes = fp1.to_le_bytes();
	let fp2 = StatementFingerprint::from_le_bytes(bytes);
	assert_eq!(fp1, fp2);
}

#[test]
fn request_fingerprint_bytes_roundtrip() {
	let (_, req1) = fp_request("FROM users FILTER {id == 1}");
	let bytes = req1.to_le_bytes();
	let req2 = RequestFingerprint::from_le_bytes(bytes);
	assert_eq!(req1, req2);
}

#[test]
fn create_queue_does_not_collide_with_other_primitives() {
	let queue = fp("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {} }");

	assert_ne!(queue, fp("CREATE TABLE ns::jobs { id: int32 }"));
	assert_ne!(queue, fp("CREATE RINGBUFFER ns::jobs { id: int32 } WITH { capacity: 10 }"));
	assert_ne!(queue, fp("CREATE SERIES ns::jobs { id: int32 } WITH { key: id }"));
}

#[test]
fn drop_queue_does_not_collide_with_other_primitives() {
	let queue = fp("DROP QUEUE ns::jobs");

	assert_ne!(queue, fp("DROP TABLE ns::jobs"));
	assert_ne!(queue, fp("DROP RINGBUFFER ns::jobs"));
	assert_ne!(queue, fp("DROP SERIES ns::jobs"));
}

#[test]
fn create_queue_identity_covers_name_namespace_and_columns() {
	let base = fp("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {} }");

	assert_ne!(base, fp("CREATE QUEUE ns::other { id: int32 } WITH { fifo: {} }"));
	assert_ne!(base, fp("CREATE QUEUE other::jobs { id: int32 } WITH { fifo: {} }"));
	assert_ne!(base, fp("CREATE QUEUE ns::jobs { id: int32, extra: utf8 } WITH { fifo: {} }"));
	assert_ne!(base, fp("CREATE QUEUE ns::jobs { id: utf8 } WITH { fifo: {} }"));
}

#[test]
fn create_queue_is_stable_across_identical_statements() {
	assert_eq!(
		fp("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {} }"),
		fp("CREATE QUEUE ns::jobs { id: int32 } WITH { fifo: {} }")
	);
}

#[test]
fn create_user_and_create_service_differ() {
	assert_ne!(fp("CREATE USER alice"), fp("CREATE SERVICE alice"));
}

#[test]
fn create_service_fingerprint_is_stable() {
	assert_eq!(fp("CREATE SERVICE alice"), fp("CREATE SERVICE alice"));
}

#[test]
fn inner_and_left_lookup_differ() {
	assert_ne!(
		fp(
			"FROM orders INNER LOOKUP { FROM users } AS u USING (user_id, u.id) WITH { emit: false, forget: { left: 10s } }"
		),
		fp(
			"FROM orders LEFT LOOKUP { FROM users } AS u USING (user_id, u.id) WITH { emit: false, forget: { left: 10s } }"
		),
	);
}

#[test]
fn lookup_and_join_differ() {
	assert_ne!(
		fp("FROM orders INNER LOOKUP { FROM users } AS u USING (user_id, u.id)"),
		fp("FROM orders INNER JOIN { FROM users } AS u USING (user_id, u.id)"),
	);
}

#[test]
fn lookup_right_object_is_part_of_the_fingerprint() {
	assert_ne!(
		fp("FROM orders INNER LOOKUP { FROM users } AS u USING (user_id, u.id) WITH { emit: false }"),
		fp("FROM orders INNER LOOKUP { FROM accounts } AS u USING (user_id, u.id) WITH { emit: false }"),
	);
}

#[test]
fn lookup_forget_value_is_not_part_of_the_pattern() {
	assert_eq!(
		fp(
			"FROM orders INNER LOOKUP { FROM users } AS u USING (user_id, u.id) WITH { emit: false, forget: { left: 10s } }"
		),
		fp(
			"FROM orders INNER LOOKUP { FROM users } AS u USING (user_id, u.id) WITH { emit: false, forget: { left: 1h } }"
		),
	);
}

#[test]
fn lookup_using_columns_are_part_of_the_fingerprint() {
	assert_ne!(
		fp("FROM orders INNER LOOKUP { FROM users } AS u USING (user_id, u.id) WITH { emit: false }"),
		fp("FROM orders INNER LOOKUP { FROM users } AS u USING (buyer_id, u.id) WITH { emit: false }"),
	);
}

fn normalized(query: &str) -> Vec<String> {
	statement_fingerprints(&Arc::from(query)).unwrap().into_iter().map(|(_, text)| text.to_string()).collect()
}

#[test]
fn the_normalized_text_joins_tokens_by_one_space_and_hides_literals() {
	// The stats show this text; source spacing or a literal value in it would give one row per spelling.
	assert_eq!(normalized("FROM  users\n\tFILTER {id == 42}"), vec!["FROM users FILTER { id == ? }"]);
	assert_eq!(
		normalized("INSERT users [{id: 1, name: 'alice', on: true, gone: none}]"),
		vec!["INSERT users [ { id : ? , name : ? , on : ? , gone : ? } ]"]
	);
}

#[test]
fn the_normalized_text_keeps_qualified_names_unspaced() {
	// A name must read as written in the stats; a space around `::` or `.` shows `test :: t` to the user.
	assert_eq!(normalized("from test::t filter { v > 10 }"), vec!["from test::t filter { v > ? }"]);
	assert_eq!(normalized("from test :: t map { t . v }"), vec!["from test::t map { t.v }"]);
}

#[test]
fn each_statement_of_a_text_gets_its_own_fingerprint_and_text() {
	// Only the parser knows where a statement ends; one fingerprint per `;` would merge the first two.
	let rql = "if $x { insert t [{ id: 1 }] } from t filter { v > 10 }; from u";

	let statements = statement_fingerprints(&Arc::from(rql)).unwrap();

	assert_eq!(statements.len(), 3);
	assert_eq!(statements[1].0, fp("from t filter { v > 99 }"), "a statement hashes alike alone and inside a text");
	assert_eq!(statements[2].0, fp("from u"));
	assert_eq!(
		normalized(rql),
		vec!["if $x { insert t [ { id : ? } ] }", "from t filter { v > ? }", "from u"],
		"a statement's text must hold its own tokens only"
	);
}

#[test]
fn booleans_share_a_fingerprint_and_none_does_not_share_with_a_number() {
	// Two fingerprints per boolean flag double the stats rows; none hashed as a number hides a different plan.
	assert_eq!(fp("FROM users FILTER {x == true}"), fp("FROM users FILTER {x == false}"));
	assert_ne!(fp("FROM users FILTER {x == none}"), fp("FROM users FILTER {x == 5}"));
}

#[test]
fn keyword_case_is_part_of_the_fingerprint() {
	// The fingerprint follows the text as written, exactly as the plan cache key does.
	assert_ne!(fp("FROM users"), fp("from users"));
}

#[test]
fn spacing_and_comments_are_not_part_of_the_fingerprint() {
	// A fingerprint that hashes raw text splits one statement shape into one stats row per formatting.
	assert_eq!(fp("FROM users FILTER {id == 1}"), fp("FROM users\n  FILTER { id == 1 } # note"));
}
