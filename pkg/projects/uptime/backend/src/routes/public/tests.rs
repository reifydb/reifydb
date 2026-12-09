// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::value::value::system_columns::column_view;
use reifydb::routine::abi::value_call::collect_batch;
use reifydb::value::error::ValueError;
use reifydb::value::value::column_view::ColumnView;
use reifydb::arrow_array::RecordBatch;
use reifydb::Frame;
use std::collections::HashMap;

use axum::extract::{Path, State};
use clap::Parser;
use reifydb::{
	Database, IdentityId, Value, WithSubsystem, server,
	value::{
		params::Params,
		value::{duration::Duration, into::IntoValue, uuid::Uuid7},
	},
};
use reifydb_uptime::migration_path;
use rustls::crypto::ring::default_provider;

use super::status;
use crate::{cli::RunArgs, state::AppState};

fn build() -> (Database, AppState) {
	let _ = default_provider().install_default();
	let db = server::memory().with_flow(|f| f).with_migrations(migration_path()).build().expect("build memory db");
	let st = AppState::new(&db, RunArgs::parse_from(["reifydb-uptime"]));
	(db, st)
}

fn params(entries: &[(&str, Value)]) -> Params {
	let map: HashMap<String, Value> = entries.iter().map(|(k, v)| ((*k).to_string(), v.clone())).collect();
	Params::from(map)
}

fn command_as(db: &Database, id: IdentityId, rql: &str, params: Params) {
	let r = db.engine().command_as(id, rql, params);
	if let Some(e) = r.error {
		panic!("command failed for [{rql}]: {e:?}");
	}
}

fn new_user(db: &Database, name: &str) -> IdentityId {
	let r = db.engine().admin_as(IdentityId::root(), &format!("CREATE USER {name}"), Params::None);
	if let Some(e) = r.error {
		panic!("create user {name} failed: {e:?}");
	}
	let r = db.engine().query_as(
		IdentityId::root(),
		"from system::identities filter { name == $name } map { id }",
		params(&[("name", Value::Utf8(name.to_string()))]),
	);
	match r.frames.first().and_then(|f| frame_column(&f, "id").expect("the column reads")).map(|c| c.get_value(0)) {
		Some(Value::IdentityId(id)) => id,
		other => panic!("unexpected identity for {name}: {other:?}"),
	}
}

fn create_monitor(db: &Database, owner: IdentityId, name: &str) -> Uuid7 {
	let id = Uuid7::generate(db.clock(), db.engine().rng());
	command_as(
		db,
		owner,
		"CALL uptime::create_monitor($id, $name, $kind, $target, $interval, $timeout, \
		 $http_method, $expected_status, $keyword, $expected_ip, $failure_threshold, $enabled)",
		params(&[
			("id", id.into_value()),
			("name", Value::Utf8(name.to_string())),
			("kind", Value::Utf8("http".to_string())),
			("target", Value::Utf8("https://example.com".to_string())),
			("interval", Duration::from_seconds(60).unwrap().into_value()),
			("timeout", Duration::from_seconds(10).unwrap().into_value()),
			("http_method", Value::none()),
			("expected_status", Value::none()),
			("keyword", Value::none()),
			("expected_ip", Value::none()),
			("failure_threshold", Value::Int16(1)),
			("enabled", Value::Bool(true)),
		]),
	);
	id
}

fn create_page(db: &Database, owner: IdentityId, slug: &str, monitor_id: Uuid7) -> Uuid7 {
	let id = Uuid7::generate(db.clock(), db.engine().rng());
	command_as(
		db,
		owner,
		"CALL uptime::create_status_page($id, $slug, $slug); \
		 CALL uptime::add_status_page_monitors($id, $monitor_ids)",
		params(&[
			("id", id.into_value()),
			("slug", Value::Utf8(slug.to_string())),
			("monitor_ids", Value::List(vec![monitor_id.into_value()])),
		]),
	);
	id
}

fn plant_member(db: &Database, caller: IdentityId, page: Uuid7, monitor_id: Uuid7) {
	command_as(
		db,
		caller,
		"INSERT uptime::status_page_monitors [{ status_page_id: $p, owner: $owner, monitor_id: $m, position: 1 }]",
		params(&[("p", page.into_value()), ("owner", caller.into_value()), ("m", monitor_id.into_value())]),
	);
}

fn published(st: &AppState, slug: &str) -> Vec<String> {
	let page = st.tokio.block_on(status(State(st.clone()), Path(slug.to_string()))).expect("public status");
	page.0.monitors.iter().map(|m| m.name.clone()).collect()
}

#[test]
fn a_member_row_planted_on_another_owners_page_is_not_published() {
	// Any user may insert member rows it owns, so a stranger's row must never reach someone else's page.
	let (db, st) = build();
	let victim = new_user(&db, "victim");
	let attacker = new_user(&db, "attacker");
	let page = create_page(&db, victim, "status", create_monitor(&db, victim, "victim monitor"));
	plant_member(&db, attacker, page, create_monitor(&db, attacker, "planted monitor"));

	assert_eq!(published(&st, "status"), vec!["victim monitor".to_string()]);
}

#[test]
fn another_owners_monitor_planted_on_a_page_is_not_published() {
	// A page owner may list any monitor id in its member rows, so a stranger's monitor must never show.
	let (db, st) = build();
	let victim = new_user(&db, "victim");
	let attacker = new_user(&db, "attacker");
	let page = create_page(&db, attacker, "mine", create_monitor(&db, attacker, "own monitor"));
	plant_member(&db, attacker, page, create_monitor(&db, victim, "victim monitor"));

	assert_eq!(published(&st, "mine"), vec!["own monitor".to_string()]);
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnView<'static>>, ValueError> {
	let batch: &'static RecordBatch = Box::leak(Box::new(collect_batch(&frame.layout, &frame.rows)?));
	column_view(batch, name)
}
