// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;

#[test]
fn from_span_name_known_prefixes() {
	assert_eq!(ProfilerCategory::from_span_name("flow::engine::apply"), Some(ProfilerCategory::Flow));
	assert_eq!(ProfilerCategory::from_span_name("flow::engine::process_batch"), Some(ProfilerCategory::Flow));
	assert_eq!(ProfilerCategory::from_span_name("transaction::commit"), Some(ProfilerCategory::Txn));
	assert_eq!(ProfilerCategory::from_span_name("store::multi::write"), Some(ProfilerCategory::Storage));
	assert_eq!(ProfilerCategory::from_span_name("store::single::scan"), Some(ProfilerCategory::Storage));
	assert_eq!(ProfilerCategory::from_span_name("store::operator::merge"), Some(ProfilerCategory::Storage));
	assert_eq!(ProfilerCategory::from_span_name("drop::range"), Some(ProfilerCategory::Storage));
	assert_eq!(ProfilerCategory::from_span_name("volcano::project"), Some(ProfilerCategory::Query));
	assert_eq!(ProfilerCategory::from_span_name("vm::executor"), Some(ProfilerCategory::Query));
	assert_eq!(ProfilerCategory::from_span_name("rql::parse"), Some(ProfilerCategory::Plan));
	assert_eq!(
		ProfilerCategory::from_span_name("ephemeral_subscription::consume"),
		Some(ProfilerCategory::EphemeralSubscription)
	);
	assert_eq!(ProfilerCategory::from_span_name("server::deliver"), Some(ProfilerCategory::Server));
	assert_eq!(ProfilerCategory::from_span_name("wire::encode_frames"), Some(ProfilerCategory::Wire));
	assert_eq!(ProfilerCategory::from_span_name("auth::authenticate"), Some(ProfilerCategory::Auth));
	assert_eq!(ProfilerCategory::from_span_name("engine::query_as"), Some(ProfilerCategory::Engine));
	assert_eq!(ProfilerCategory::from_span_name("executor::compile"), Some(ProfilerCategory::Engine));
	assert_eq!(ProfilerCategory::from_span_name("session::query"), Some(ProfilerCategory::Engine));
	assert_eq!(ProfilerCategory::from_span_name("mutate::table::insert"), Some(ProfilerCategory::Mutate));
	assert_eq!(ProfilerCategory::from_span_name("http::query"), Some(ProfilerCategory::Transport));
	assert_eq!(
		ProfilerCategory::from_span_name("dispatch::send_server_message"),
		Some(ProfilerCategory::Transport)
	);
	assert_eq!(ProfilerCategory::from_span_name("task::spawn"), Some(ProfilerCategory::Task));
	assert_eq!(ProfilerCategory::from_span_name("policy::enforce"), Some(ProfilerCategory::Policy));
	assert_eq!(ProfilerCategory::from_span_name("extern_c::callback"), Some(ProfilerCategory::ExternC));
	assert_eq!(ProfilerCategory::from_span_name("procedure::extern_c::execute"), Some(ProfilerCategory::ExternC));
	assert_eq!(ProfilerCategory::from_span_name("transform::extern_c::apply"), Some(ProfilerCategory::ExternC));

	assert_eq!(ProfilerCategory::from_span_name("flow::extern_c::vtable_call"), Some(ProfilerCategory::ExternC));
	assert_eq!(ProfilerCategory::from_span_name("flow::engine::apply"), Some(ProfilerCategory::Flow));
}

#[test]
fn catalog_split_out_of_plan() {
	assert_eq!(ProfilerCategory::from_span_name("catalog::column::find_by_name"), Some(ProfilerCategory::Catalog));
	assert_eq!(ProfilerCategory::from_span_name("rql::plan"), Some(ProfilerCategory::Plan));
}

#[test]
fn from_span_name_new_subsystem_prefixes() {
	assert_eq!(ProfilerCategory::from_span_name("cache::row_shape::load"), Some(ProfilerCategory::Cache));
	assert_eq!(ProfilerCategory::from_span_name("shape_store::create"), Some(ProfilerCategory::RowShape));

	assert_eq!(ProfilerCategory::from_span_name("row_shape_registry::load"), Some(ProfilerCategory::RowShape));
	assert_eq!(ProfilerCategory::from_span_name("api::stop_fast"), Some(ProfilerCategory::Api));
	assert_eq!(ProfilerCategory::from_span_name("actor::task_pool"), Some(ProfilerCategory::Actor));
}

#[test]
fn from_span_name_flow_covers_non_engine_prefixes() {
	assert_eq!(ProfilerCategory::from_span_name("flow::coordinator::consume"), Some(ProfilerCategory::Flow));
	assert_eq!(ProfilerCategory::from_span_name("flow::pool::submit"), Some(ProfilerCategory::Flow));
	assert_eq!(ProfilerCategory::from_span_name("flow::actor::tick"), Some(ProfilerCategory::Flow));
	assert_eq!(ProfilerCategory::from_span_name("flow::engine::apply"), Some(ProfilerCategory::Flow));
}

#[test]
fn from_span_name_queue_prefix() {
	assert_eq!(ProfilerCategory::from_span_name("queue::claim"), Some(ProfilerCategory::Queue));
	assert_eq!(ProfilerCategory::from_span_name("queue::lease_timeout::slice"), Some(ProfilerCategory::Queue));
	assert_eq!(ProfilerCategory::from_span_name("queue::interceptor::enqueue"), Some(ProfilerCategory::Queue));

	assert_eq!(ProfilerCategory::from_span_name("queues::other"), None);
	assert_eq!(ProfilerCategory::from_span_name("queue"), None);
	assert_eq!(
		ProfilerCategory::from_span_name("catalog::queue::create"),
		Some(ProfilerCategory::Catalog),
		"queue DDL stays with the other catalog spans"
	);
}

#[test]
fn from_span_name_unknown_returns_none() {
	assert_eq!(ProfilerCategory::from_span_name("random::other::name"), None);
	assert_eq!(ProfilerCategory::from_span_name(""), None);
	assert_eq!(ProfilerCategory::from_span_name("tracing::subsystem::start"), None);
}

#[test]
fn id_roundtrip() {
	for c in ALL_CATEGORIES {
		assert_eq!(ProfilerCategory::from_id(c.as_id()), Some(c));
	}
	assert_eq!(ProfilerCategory::from_id(ProfilerCategoryId(CATEGORY_COUNT as u8)), None);
	assert_eq!(ProfilerCategory::from_id(ProfilerCategoryId(255)), None);
}

#[test]
fn category_set_membership() {
	let mut s = CategorySet::empty();
	assert!(s.is_empty());
	s.insert(ProfilerCategory::Flow);
	assert!(s.contains(ProfilerCategory::Flow));
	assert!(!s.contains(ProfilerCategory::Query));
	s.insert(ProfilerCategory::Query);
	assert!(s.contains(ProfilerCategory::Query));
	s.remove(ProfilerCategory::Flow);
	assert!(!s.contains(ProfilerCategory::Flow));

	let all = CategorySet::all();
	for c in ALL_CATEGORIES {
		assert!(all.contains(c));
	}
}

#[test]
fn category_set_default_insert_is_trace() {
	let mut s = CategorySet::empty();
	s.insert(ProfilerCategory::Flow);
	assert_eq!(s.level_for(ProfilerCategory::Flow), Some(ProfilerLevel::Trace));
}

#[test]
fn category_set_per_category_level() {
	let mut s = CategorySet::empty();
	s.insert_at(ProfilerCategory::Flow, ProfilerLevel::Trace);
	s.insert_at(ProfilerCategory::Query, ProfilerLevel::Debug);
	s.insert_at(ProfilerCategory::Storage, ProfilerLevel::Info);

	assert_eq!(s.level_for(ProfilerCategory::Flow), Some(ProfilerLevel::Trace));
	assert_eq!(s.level_for(ProfilerCategory::Query), Some(ProfilerLevel::Debug));
	assert_eq!(s.level_for(ProfilerCategory::Storage), Some(ProfilerLevel::Info));
	assert_eq!(s.level_for(ProfilerCategory::Plan), None);

	assert!(s.contains(ProfilerCategory::Flow));
	assert!(s.contains(ProfilerCategory::Query));
	assert!(s.contains(ProfilerCategory::Storage));
	assert!(!s.contains(ProfilerCategory::Plan));
}

#[test]
fn category_set_with_level_round_trips() {
	let s = CategorySet::empty()
		.with_level(ProfilerCategory::Flow, ProfilerLevel::Trace)
		.with_level(ProfilerCategory::Plan, ProfilerLevel::Debug);
	assert_eq!(s.level_for(ProfilerCategory::Flow), Some(ProfilerLevel::Trace));
	assert_eq!(s.level_for(ProfilerCategory::Plan), Some(ProfilerLevel::Debug));
	assert_eq!(s.level_for(ProfilerCategory::Query), None);
}

#[test]
fn category_set_all_at_sets_uniform_level() {
	let s = CategorySet::all_at(ProfilerLevel::Debug);
	for c in ALL_CATEGORIES {
		assert_eq!(s.level_for(c), Some(ProfilerLevel::Debug));
	}
}

#[test]
fn profile_level_admits_at_or_less_verbose() {
	assert!(ProfilerLevel::Debug.admits(&Level::DEBUG));
	assert!(ProfilerLevel::Debug.admits(&Level::INFO));
	assert!(ProfilerLevel::Debug.admits(&Level::WARN));
	assert!(ProfilerLevel::Debug.admits(&Level::ERROR));
	assert!(!ProfilerLevel::Debug.admits(&Level::TRACE));

	assert!(ProfilerLevel::Trace.admits(&Level::TRACE));
	assert!(!ProfilerLevel::Error.admits(&Level::WARN));
}
