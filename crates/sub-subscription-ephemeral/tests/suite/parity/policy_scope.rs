// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

// Table `from` policies must scope subscription live diffs per subscriber identity, not only hydration; a flow
// filter evaluated with an empty symbol table hands every authenticated subscriber every tenant's changes. Also
// covers $name references, which must resolve at change time from the params the subscription was created with.

use std::{collections::HashMap, sync::Arc};

use reifydb::Params;
use reifydb_codec::frame::Frame;
use reifydb_model::interface::{
	catalog::ephemeral_subscription::{EphemeralSubscribeOptions, HydrationConfig},
	change::StagedBatch,
};
use reifydb_testing::{db::TestDb, prelude::*};
use reifydb_value::{
	error::ValueError,
	value::{Value, identity::IdentityId},
};

use crate::parity::common::{
	ColumnValues, collect_rows, column_values, drain_after_consumer_caught_up, extract_sub_id,
};

fn lookup_identity(db: &TestDb, name: &str) -> IdentityId {
	let frames = db.query(&format!("from system::identities filter {{ name == '{name}' }}"));
	let frame = frames.first().expect("identity frame");
	let col = frame_column(&frame, "id").unwrap().expect("id column");
	match col.get_value(0) {
		Value::IdentityId(id) => id,
		other => panic!("unexpected identity value: {other:?}"),
	}
}

fn setup() -> (TestDb, IdentityId, IdentityId) {
	let db = TestDb::builder().running_clock().memory();
	db.admin("create namespace app");
	db.admin("create table app::docs { owner_id: identityid, content: utf8 }");
	db.admin("create user alice");
	db.admin("create user bob");
	db.admin("create session policy allow_ephemeral_subscribe { ephemeral_subscription: { filter { true } } }");
	db.admin("create table policy docs_owner on app::docs { from: { filter { owner_id == $identity.id } } }");
	let alice = lookup_identity(&db, "alice");
	let bob = lookup_identity(&db, "bob");
	(db, alice, bob)
}

fn insert_docs(db: &TestDb, alice: IdentityId, bob: IdentityId) {
	db.command(&format!("insert app::docs [\
		 {{ owner_id: cast('{alice}', identityid), content: 'alice-doc' }}, \
		 {{ owner_id: cast('{bob}', identityid), content: 'bob-doc' }}]"));
}

fn contents(batches: &[StagedBatch]) -> Vec<String> {
	let mut out = Vec::new();
	for (_, layout, rows) in batches {
		let cols = &collect_rows(&layout, &rows).unwrap();
		let Some(content) = column_values(cols, "content").unwrap() else {
			continue;
		};
		for i in 0..cols.num_rows() {
			match content.get_value(i) {
				Value::Utf8(s) => out.push(s),
				other => panic!("unexpected content value: {other:?}"),
			}
		}
	}
	out.sort();
	out
}

#[test]
fn from_policy_scopes_live_diffs_per_subscriber() {
	// Alice subscribes to the raw table with no filter of her own, so only the injected from-policy can keep
	// bob's rows out of her live diffs.
	let (db, alice, bob) = setup();

	let outcome = db
		.engine()
		.ephemeral_subscribe_as(
			alice,
			"from app::docs",
			Params::None,
			EphemeralSubscribeOptions {
				hydration: HydrationConfig {
					enabled: false,
					rows_max: None,
				},
				..EphemeralSubscribeOptions::default()
			},
		)
		.expect("subscribe as alice failed");
	let sub_id = extract_sub_id(outcome);

	insert_docs(&db, alice, bob);

	let batches = drain_after_consumer_caught_up(&db, sub_id);
	assert_eq!(
		contents(&batches),
		vec!["alice-doc".to_string()],
		"alice's subscription must only ever deliver her own rows"
	);
}

#[test]
fn root_ephemeral_subscription_bypasses_policies() {
	// Root bypasses policies, so scoping subscriber diffs must not slide into applying default-deny to root.
	let (db, alice, bob) = setup();

	let outcome = db
		.engine()
		.ephemeral_subscribe_as(
			IdentityId::root(),
			"from app::docs",
			Params::None,
			EphemeralSubscribeOptions {
				hydration: HydrationConfig {
					enabled: false,
					rows_max: None,
				},
				..EphemeralSubscribeOptions::default()
			},
		)
		.expect("subscribe as root failed");
	let sub_id = extract_sub_id(outcome);

	insert_docs(&db, alice, bob);

	let batches = drain_after_consumer_caught_up(&db, sub_id);
	assert_eq!(
		contents(&batches),
		vec!["alice-doc".to_string(), "bob-doc".to_string()],
		"root must see all tenants' rows"
	);
}

#[test]
fn non_matching_subscriber_receives_no_diffs() {
	// A subscriber whose rows never match must receive nothing while other tenants' changes stream past.
	let (db, alice, bob) = setup();

	let outcome = db
		.engine()
		.ephemeral_subscribe_as(
			bob,
			"from app::docs",
			Params::None,
			EphemeralSubscribeOptions {
				hydration: HydrationConfig {
					enabled: false,
					rows_max: None,
				},
				..EphemeralSubscribeOptions::default()
			},
		)
		.expect("subscribe as bob failed");
	let sub_id = extract_sub_id(outcome);

	db.command(&format!("insert app::docs [{{ owner_id: cast('{alice}', identityid), content: 'alice-doc' }}]"));

	let batches = drain_after_consumer_caught_up(&db, sub_id);
	assert_eq!(contents(&batches), Vec::<String>::new(), "bob must not receive alice's diffs");
}

#[test]
fn ephemeral_subscription_params_resolve_in_flow_filters() {
	// A $name in the body must resolve at change time from the creation params. Root keeps policy injection
	// out of the picture so the assertion isolates parameter resolution.
	let (db, alice, bob) = setup();

	let mut named = HashMap::new();
	named.insert("wanted".to_string(), Value::Utf8("bob-doc".to_string()));
	let outcome = db
		.engine()
		.ephemeral_subscribe_as(
			IdentityId::root(),
			"from app::docs filter { content == $wanted }",
			Params::Named(Arc::new(named)),
			EphemeralSubscribeOptions {
				hydration: HydrationConfig {
					enabled: false,
					rows_max: None,
				},
				..EphemeralSubscribeOptions::default()
			},
		)
		.expect("subscribe with params failed");
	let sub_id = extract_sub_id(outcome);

	insert_docs(&db, alice, bob);

	let batches = drain_after_consumer_caught_up(&db, sub_id);
	assert_eq!(
		contents(&batches),
		vec!["bob-doc".to_string()],
		"only rows matching the $wanted param must be delivered"
	);
}

fn frame_column(frame: &Frame, name: &str) -> Result<Option<ColumnValues>, ValueError> {
	column_values(&collect_rows(&frame.layout, &frame.rows)?, name)
}
