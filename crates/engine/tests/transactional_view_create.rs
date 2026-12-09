// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::system_columns::column_view;
use reifydb_routine_abi::value_call::collect_batch;
use reifydb_value::error::ValueError;
use reifydb_value::value::column_view::ColumnView;
use arrow_array::RecordBatch;
use reifydb_codec::frame::Frame;
use reifydb_test_harness::engine::TestEngine;
use reifydb_value::{params::Params, value::identity::IdentityId};

fn refused(t: &TestEngine, rql: &str) -> (String, String) {
	let r = t.inner().admin_as(IdentityId::system(), rql, Params::None);
	let diagnostic = r.error.expect("the create must be refused").diagnostic();
	(diagnostic.code.to_string(), diagnostic.message.to_string())
}

fn view_count(t: &TestEngine) -> usize {
	TestEngine::row_count(&t.query("from system::views filter {name == 'v'}"))
}

#[test]
fn create_transactional_view_stores_the_view_and_its_flow() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE ns");
	t.admin("CREATE TABLE ns::src { id: int32 }");

	let frames = t.admin("CREATE TRANSACTIONAL VIEW ns::v { id: int32 } AS { FROM ns::src }");

	let created = frame_column(&frames[0], "created").unwrap().unwrap().get_value(0);
	assert_eq!(created.to_string(), "true");
	let views = t.query("from system::views filter {name == 'v'}");
	let kind = frame_column(&views[0], "kind").unwrap().unwrap().get_value(0);
	assert_eq!(kind.to_string(), "transactional");
	assert_eq!(TestEngine::row_count(&t.query("from system::flows filter {name == 'v'}")), 1);
}

#[test]
fn a_join_is_refused_with_flow_084() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE ns");
	t.admin("CREATE TABLE ns::src { id: int32 }");
	t.admin("CREATE TABLE ns::other { id: int32 }");

	let (code, message) = refused(
		&t,
		"CREATE TRANSACTIONAL VIEW ns::v { id: int32 } AS { FROM ns::src inner join { FROM ns::other } as o using (id, o.id) }",
	);

	assert_eq!(code, "FLOW_084", "got: {message}");
	assert!(message.contains("join"), "got: {message}");
	assert_eq!(view_count(&t), 0);
}

#[test]
fn a_ring_buffer_source_is_refused_with_flow_084() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE ns");
	t.admin("CREATE RINGBUFFER ns::rb { id: int32 } WITH { capacity: 10 }");

	let (code, message) = refused(&t, "CREATE TRANSACTIONAL VIEW ns::v { id: int32 } AS { FROM ns::rb }");

	assert_eq!(code, "FLOW_084", "got: {message}");
	assert!(message.contains("ring buffer source"), "got: {message}");
	assert_eq!(view_count(&t), 0);
}

#[test]
fn ring_buffer_storage_is_refused_with_flow_084() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE ns");
	t.admin("CREATE TABLE ns::src { id: int32 }");

	let (code, message) = refused(
		&t,
		"CREATE TRANSACTIONAL RINGBUFFER VIEW ns::v { id: int32 } WITH { capacity: 10 } AS { FROM ns::src }",
	);

	assert_eq!(code, "FLOW_084", "got: {message}");
	assert!(message.contains("ring buffer storage"), "got: {message}");
	assert_eq!(view_count(&t), 0);
}

#[test]
fn series_storage_is_refused_with_flow_084() {
	// The transactional flow runtime has no series sink, so a series view must be refused when it is created
	// rather than accepted and left to fail when its flow is registered.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE ns");
	t.admin("CREATE TABLE ns::src { id: int32, region: utf8 } WITH { time: processing }");

	let (code, message) = refused(
		&t,
		"CREATE TRANSACTIONAL SERIES VIEW ns::v { id: int32, region: utf8 } WITH { precision: millisecond, partition: { by: { region } } } AS { FROM ns::src }",
	);

	assert_eq!(code, "FLOW_084", "got: {message}");
	assert!(message.contains("series storage"), "got: {message}");
	assert_eq!(view_count(&t), 0);
	assert_eq!(TestEngine::row_count(&t.query("from system::flows filter {name == 'v'}")), 0);
}

#[test]
fn a_row_ttl_is_refused_with_flow_084() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE ns");
	t.admin("CREATE TABLE ns::src { id: int32 }");

	let (code, message) = refused(
		&t,
		"CREATE TRANSACTIONAL VIEW ns::v { id: int32 } WITH { row: { ttl: 1h } } AS { FROM ns::src }",
	);

	assert_eq!(code, "FLOW_084", "got: {message}");
	assert!(message.contains("ttl"), "got: {message}");
	assert_eq!(view_count(&t), 0);
}

#[test]
fn reading_a_deferred_view_is_refused_with_flow_085() {
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE ns");
	t.admin("CREATE TABLE ns::src { id: int32 }");
	t.admin("CREATE DEFERRED VIEW ns::d { id: int32 } AS { FROM ns::src }");

	let (code, message) = refused(&t, "CREATE TRANSACTIONAL VIEW ns::v { id: int32 } AS { FROM ns::d }");

	assert_eq!(code, "FLOW_085", "got: {message}");
	assert!(message.contains("deferred view d"), "got: {message}");
	assert_eq!(view_count(&t), 0);
}

#[test]
fn create_transactional_view_with_non_query_body_is_rejected_with_query_005() {
	// A non-query AS body must fail with QUERY_005 before the activation seam, never with SUBS_010.
	let t = TestEngine::new();
	t.admin("CREATE NAMESPACE ns");
	t.admin("CREATE TABLE ns::src { id: int32 }");

	let r = t.inner().admin_as(
		IdentityId::system(),
		"CREATE TRANSACTIONAL VIEW ns::v { id: int32 } AS { CREATE TABLE ns::other { id: int32 } }",
		Params::None,
	);
	let diagnostic = r.error.expect("a transactional view whose AS body is DDL must be rejected").diagnostic();
	assert_eq!(diagnostic.code, "QUERY_005", "got: {}", diagnostic.message);
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
