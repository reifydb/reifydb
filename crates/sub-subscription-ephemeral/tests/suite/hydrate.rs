// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet},
	thread,
};

use reifydb::Params;
use reifydb_codec::{
	result_set::ResultSet,
	row::{layout::RowLayout, view::Row},
};
use reifydb_engine_api::ephemeral_subscription::{EphemeralSubscriptionServiceRef, HydrateError};
use reifydb_engine_impl::engine::EngineInternals;
use reifydb_model::interface::catalog::{
	ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscribeOutcome, EphemeralSubscriptionRows},
	id::ephemeral_subscription::EphemeralSubscriptionId,
};
use reifydb_sub_subscription_ephemeral::subsystem::EphemeralSubscriptionSubsystem;
use reifydb_subscription::store::commits::Commits;
use reifydb_testing::{
	db::TestDb,
	flow::rows::{row_values, typed_columns},
	prelude::*,
};
use reifydb_transaction_api::{multi::lease::VersionLeaseGuard, staged::StagedBatch};
use reifydb_value::{
	error::ValueError,
	value::{
		Value, change_op::ChangeOp, datetime::DateTime, duration::Duration,
		ephemeral_subscription::hydrate_rows::HydrateRows, identity::IdentityId, row_number::RowNumber,
		system_columns::SystemColumn, value_type::field::FieldType,
	},
};

const ROWS_BATCHED: usize = 500;
const ROWS_RING: usize = 2000;

fn extract_sub_id(outcome: EphemeralSubscribeOutcome) -> EphemeralSubscriptionId {
	match outcome {
		EphemeralSubscribeOutcome::Local {
			id,
		} => id,
		EphemeralSubscribeOutcome::Remote {
			address,
			..
		} => panic!("expected a local subscription, got a remote one at {}", address),
	}
}

fn engine_lease_service(db: &TestDb) -> (VersionLeaseGuard, EphemeralSubscriptionServiceRef) {
	let engine = db.engine();
	let (_, lease) = engine.acquire_current_snapshot_lease().expect("acquire lease");
	let sub_service = engine.services().ioc.resolve::<EphemeralSubscriptionServiceRef>().expect("resolve service");
	(lease, sub_service)
}

fn seed_id_qty(db: &TestDb, table: &str, rows: usize) {
	let mut insert_stmt = format!("INSERT {} [", table);
	for i in 0..rows {
		if i > 0 {
			insert_stmt.push(',');
		}
		insert_stmt.push_str(&format!("{{id: {}, qty: {}}}", i, i * 2));
	}
	insert_stmt.push(']');
	db.command(&insert_stmt);
}

fn hydrating(rows: u64) -> EphemeralSubscribeOptions {
	EphemeralSubscribeOptions {
		rows: EphemeralSubscriptionRows {
			hydrate: Some(HydrateRows::new(rows)),
			rows_max: None,
		},
		..EphemeralSubscribeOptions::default()
	}
}

fn create_and_setup(
	db: &TestDb,
	query: &str,
	hydrate: u64,
) -> (EphemeralSubscriptionId, VersionLeaseGuard, EphemeralSubscriptionServiceRef) {
	let outcome = db
		.engine()
		.ephemeral_subscribe_as(IdentityId::root(), query, Params::None, hydrating(hydrate))
		.expect("subscribe as root");
	let sub_id = extract_sub_id(outcome);
	let (lease, sub_service) = engine_lease_service(db);
	thread::sleep(Duration::from_milliseconds(50).unwrap().to_std());
	(sub_id, lease, sub_service)
}

#[test]
fn hydrate_returns_existing_rows_at_pinned_version() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::orders { id: int32, qty: int32 }");

	db.command("INSERT app::orders [{id: 1, qty: 10}, {id: 2, qty: 20}, {id: 3, qty: 30}]");

	let (sub_id, lease, sub_service) = create_and_setup(&db, "from app::orders", 1024);

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	let total_rows: usize = outcome.batches.iter().map(|batch| batch.rows.len()).sum();
	assert_eq!(total_rows, 3, "snapshot should contain 3 seeded rows");
}

#[test]
fn hydrate_500_rows_stages_scan_result_set_batches_not_one_per_row() {
	// Batch count must track scan result sets, never row count: a Change per row re-pays the fixed process cost per
	// row.

	let db = TestDb::builder().running_clock().memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::wide { id: int32 }");

	let mut insert_stmt = String::from("INSERT app::wide [");
	for i in 0..ROWS_BATCHED {
		if i > 0 {
			insert_stmt.push(',');
		}
		insert_stmt.push_str(&format!("{{id: {}}}", i));
	}
	insert_stmt.push(']');
	db.command(&insert_stmt);

	let (sub_id, lease, sub_service) = create_and_setup(&db, "from app::wide", ROWS_BATCHED as u64);

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	let total_rows: usize = outcome.batches.iter().map(|batch| batch.rows.len()).sum();
	assert_eq!(total_rows, ROWS_BATCHED, "batching must not drop or duplicate snapshot rows");

	assert!(
		outcome.batches.len() <= 8,
		"snapshot of {} rows staged {} batches; batch count must follow scan result sets, not row count",
		ROWS_BATCHED,
		outcome.batches.len()
	);
}

#[test]
fn hydrate_delivers_every_row_of_a_snapshot_larger_than_the_delivery_ring() {
	// Take stages one batch per admitted row, so 2000 rows overrun the 1024-batch ring and evict the oldest before
	// drain.

	let db = TestDb::builder().running_clock().memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::deep { id: int32, qty: int32 }");
	seed_id_qty(&db, "app::deep", ROWS_RING);

	let (sub_id, lease, sub_service) = create_and_setup(&db, "from app::deep | take 2000", 5000);

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	let total_rows: usize = outcome.batches.iter().map(|batch| batch.rows.len()).sum();
	assert_eq!(total_rows, ROWS_RING, "snapshot must carry every row the query returned, not the ring's last 1024");
}

fn seed_backdated(db: &TestDb, table: &str, rows: &[(i32, u64)]) {
	// Row numbers ascend with insertion order while #time does not, which is what a backfill produces.
	for (id, at_millis) in rows {
		db.mock_clock().set_millis(*at_millis);
		db.command(&format!("INSERT {} [{{id: {}, qty: {}}}]", table, id, id * 2));
	}
}

fn announced_ids(batches: &[StagedBatch]) -> Vec<i32> {
	let mut out = Vec::new();
	for StagedBatch {
		layout,
		rows,
		..
	} in batches
	{
		let batch = &collect_rows(&layout, &rows).unwrap();
		let id_col = column_values(batch, "id").unwrap().expect("id column");
		for row_idx in 0..batch.num_rows() {
			match id_col.get_value(row_idx) {
				Value::Int32(v) => out.push(v),
				other => panic!("expected Int32 id, got {:?}", other),
			}
		}
	}
	out
}

#[test]
fn hydrate_take_selects_the_newest_by_time_not_by_row_number() {
	// Take must keep the newest #time, never the highest row number.
	let db = TestDb::builder().mock_time(DateTime::from_millis(1_000)).memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::backfill { id: int32, qty: int32 }");

	seed_backdated(&db, "app::backfill", &[(1, 5_000), (2, 4_000), (3, 3_000), (4, 2_000), (5, 1_000)]);

	let (sub_id, lease, sub_service) = create_and_setup(&db, "from app::backfill | take 2", 50);

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	let mut got = announced_ids(&outcome.batches);
	got.sort();
	assert_eq!(got, vec![1, 2], "take 2 must announce the two newest rows by #time, which are ids 1 and 2");
}

#[test]
fn hydrate_take_breaks_time_ties_by_row_number() {
	// One bulk insert stamps every row with the same #time, so only the row-number tiebreak picks the window.
	let db = TestDb::builder().mock_time(DateTime::from_millis(1_000)).memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::tied { id: int32, qty: int32 }");
	seed_id_qty(&db, "app::tied", 20);

	let (sub_id, lease, sub_service) = create_and_setup(&db, "from app::tied | take 3", 50);

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	let mut got = announced_ids(&outcome.batches);
	got.sort();
	assert_eq!(got, vec![17, 18, 19], "tied #time must fall back to the highest row numbers, ids 17..19");
}

#[test]
fn hydrate_snapshot_announces_enters_only() {
	// A hydration starts from an empty subscriber, so any update or remove retracts a row the same snapshot just
	// announced.
	let db = TestDb::builder().running_clock().memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::churn { id: int32, qty: int32 }");
	seed_id_qty(&db, "app::churn", 50);

	let (sub_id, lease, sub_service) = create_and_setup(&db, "from app::churn | take 5", 50);

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	for StagedBatch {
		op,
		..
	} in &outcome.batches
	{
		assert_eq!(*op, ChangeOp::Enter, "hydration snapshot must announce enters only, saw op={:?}", op);
	}
}

#[test]
fn hydrate_never_announces_a_remove_for_a_row_it_did_not_announce() {
	// A retraction for a row the subscriber never received is a phantom it cannot apply, which desyncs the client
	// forever.
	let db = TestDb::builder().running_clock().memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::phantom { id: int32, qty: int32 }");
	seed_id_qty(&db, "app::phantom", 50);

	let (sub_id, lease, sub_service) = create_and_setup(&db, "from app::phantom | take 5", 50);

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	let mut announced: HashSet<u64> = HashSet::new();
	let mut seen = 0usize;
	for StagedBatch {
		op,
		layout,
		rows,
		..
	} in &outcome.batches
	{
		let batch = &collect_rows(&layout, &rows).unwrap();
		let row_numbers = row_numbers(batch).unwrap();
		assert_eq!(
			row_numbers.len(),
			batch.num_rows(),
			"row numbers must cover the batch or this guard cannot identify the rows it checks"
		);
		for row_number in row_numbers.iter() {
			let row = row_number.value();
			seen += 1;
			match op {
				ChangeOp::Insert | ChangeOp::Enter => {
					announced.insert(row);
				}
				ChangeOp::Update | ChangeOp::Remove | ChangeOp::Leave => assert!(
					announced.contains(&row),
					"an op targeting row {} arrived before any batch announced it",
					row
				),
			}
		}
	}

	assert!(seen > 0, "the fixture must deliver rows or this guard passes vacuously");
}

#[test]
fn hydrate_takes_the_newest_rows_and_no_more() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::big { id: int32 }");

	let mut insert_stmt = String::from("INSERT app::big [");
	for i in 0..50 {
		if i > 0 {
			insert_stmt.push(',');
		}
		insert_stmt.push_str(&format!("{{id: {}}}", i));
	}
	insert_stmt.push(']');
	db.command(&insert_stmt);

	let (sub_id, lease, sub_service) = create_and_setup(&db, "from app::big", 10);

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	assert_eq!(
		announced_ids(&outcome.batches),
		(40..50).rev().collect::<Vec<_>>(),
		"ten rows were asked for, so the ten newest must arrive newest first"
	);
}

#[test]
fn hydrate_caps_the_rows_a_take_outputs_not_the_rows_it_reads() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::big { id: int32 }");

	let mut insert_stmt = String::from("INSERT app::big [");
	for i in 0..50 {
		if i > 0 {
			insert_stmt.push(',');
		}
		insert_stmt.push_str(&format!("{{id: {}}}", i));
	}
	insert_stmt.push(']');
	db.command(&insert_stmt);

	let (sub_id, lease, sub_service) = create_and_setup(&db, "from app::big | take 5", 10);

	sub_service
		.hydrate(sub_id, IdentityId::root(), lease)
		.expect("hydrate succeeds: take 5 outputs 5 rows, under a cap of 10");
}

#[test]
fn hydrate_applies_the_filter_before_the_take() {
	let db = TestDb::builder().running_clock().memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::events { id: int32, kind: utf8 }");

	let mut insert_stmt = String::from("INSERT app::events [");
	let mut first = true;
	for kind in ["a", "b", "c"] {
		for i in 0..100 {
			if !first {
				insert_stmt.push(',');
			}
			first = false;
			insert_stmt.push_str(&format!("{{id: {}, kind: '{}'}}", i, kind));
		}
	}
	insert_stmt.push(']');
	db.command(&insert_stmt);

	let (sub_id, lease, sub_service) =
		create_and_setup(&db, "from app::events | filter { kind == 'b' } | take 5", 5);

	// Take must run after the filter, otherwise it keeps 5 'a' rows the filter drops and the snapshot is empty.
	let outcome = sub_service
		.hydrate(sub_id, IdentityId::root(), lease)
		.expect("hydrate succeeds at cap=5 (matches TAKE 5)");

	let total_rows: usize = outcome.batches.iter().map(|batch| batch.rows.len()).sum();
	assert!(total_rows > 0, "snapshot must deliver at least one filtered row");

	for StagedBatch {
		layout,
		rows,
		..
	} in &outcome.batches
	{
		let cols = &collect_rows(&layout, &rows).unwrap();
		let kind_col = column_values(cols, "kind").unwrap().expect("kind column present");
		for i in 0..cols.num_rows() {
			match kind_col.get_value(i) {
				Value::Utf8(s) => assert_eq!(s, "b", "filter must restrict to kind == 'b'"),
				other => panic!("unexpected kind value: {:?}", other),
			}
		}
	}
}

#[test]
fn hydrate_bounds_a_take_followed_by_a_filter_by_its_limit() {
	// A filter after the take must not lift the bound: 50 source rows still fit a cap of 5.
	let db = TestDb::builder().running_clock().memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::big { id: int32, qty: int32 }");
	seed_id_qty(&db, "app::big", 50);

	let (sub_id, lease, sub_service) = create_and_setup(&db, "from app::big | take 5 | filter { qty * 2 > 0 }", 5);

	sub_service
		.hydrate(sub_id, IdentityId::root(), lease)
		.expect("hydrate succeeds: take 5 bounds the output even with a filter after it");
}

#[test]
fn hydrate_bounds_a_take_after_map_by_its_limit() {
	// Map is one row in, one row out, so the take below it selects the same rows at the source.
	let db = TestDb::builder().running_clock().memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::mapped { id: int32, qty: int32 }");
	seed_id_qty(&db, "app::mapped", 50);

	let (sub_id, lease, sub_service) = create_and_setup(&db, "from app::mapped | map { id, qty } | take 5", 5);

	sub_service
		.hydrate(sub_id, IdentityId::root(), lease)
		.expect("hydrate succeeds: take 5 after map outputs 5 rows, so cap=5 holds");
}

#[test]
fn hydrate_bounds_a_take_after_extend_by_its_limit() {
	// Extend adds a column without changing cardinality or order, so a source take is exact.
	let db = TestDb::builder().running_clock().memory();

	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::extended { id: int32, qty: int32 }");
	seed_id_qty(&db, "app::extended", 50);

	let (sub_id, lease, sub_service) =
		create_and_setup(&db, "from app::extended | extend { qty_x2: qty * 2 } | take 5", 5);

	sub_service
		.hydrate(sub_id, IdentityId::root(), lease)
		.expect("hydrate succeeds: take 5 after extend outputs 5 rows, so cap=5 holds");
}

fn ephemeral_subscribe_with_params(
	db: &TestDb,
	identity: IdentityId,
	query: &str,
	params: Params,
	hydrate: u64,
) -> (EphemeralSubscriptionId, VersionLeaseGuard, EphemeralSubscriptionServiceRef) {
	let outcome = db
		.engine()
		.ephemeral_subscribe_as(identity, query, params, hydrating(hydrate))
		.expect("subscribe failed");
	let sub_id = extract_sub_id(outcome);
	let (lease, sub_service) = engine_lease_service(db);
	thread::sleep(Duration::from_milliseconds(50).unwrap().to_std());
	(sub_id, lease, sub_service)
}

fn monitor_param(monitor: &str) -> Params {
	Params::from(HashMap::from([("monitor".to_string(), Value::Utf8(monitor.to_string()))]))
}

fn seed_two_monitors(db: &TestDb, rows: usize) {
	// Even ids belong to monitor a and odd ids to b, so every other row is one the filter must drop.
	let mut insert_stmt = String::from("INSERT app::checks [");
	for i in 0..rows {
		if i > 0 {
			insert_stmt.push(',');
		}
		let monitor = if i % 2 == 0 {
			"a"
		} else {
			"b"
		};
		insert_stmt.push_str(&format!("{{id: {}, monitor: '{}'}}", i, monitor));
	}
	insert_stmt.push(']');
	db.command(&insert_stmt);
}

fn two_monitor_db() -> TestDb {
	let db = TestDb::builder().running_clock().memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::checks { id: int32, monitor: utf8 }");
	seed_two_monitors(&db, 60);
	db
}

fn lookup_identity(db: &TestDb, name: &str) -> IdentityId {
	let result_sets = db.query(&format!("from system::identities filter {{ name == '{name}' }}"));
	let result_set = result_sets.first().expect("identity result set");
	let col = result_set_column(&result_set, "id").unwrap().expect("id column");
	match col.get_value(0) {
		Value::IdentityId(id) => id,
		other => panic!("unexpected identity value: {other:?}"),
	}
}

fn drain_live(db: &TestDb, sub_id: EphemeralSubscriptionId) -> Vec<StagedBatch> {
	let target = db.progress().tx().current().expect("current version");
	let caught_up =
		db.progress().reader().wait_for_ephemeral_subscription(target, Duration::from_seconds(10).unwrap());
	assert!(caught_up, "commit log consumer did not reach {:?}", target);
	let subsystem = db.subsystem::<EphemeralSubscriptionSubsystem>().expect("subscription subsystem present");
	subsystem.store().drain(&sub_id, Commits::new(usize::MAX)).into_iter().flatten().collect()
}

fn ids_with_op(batches: &[StagedBatch], want: ChangeOp) -> Vec<i32> {
	let only: Vec<StagedBatch> = batches.iter().filter(|batch| batch.op == want).cloned().collect();
	announced_ids(&only)
}

#[test]
fn hydrate_bounds_a_param_filtered_take_by_its_limit_not_by_the_matching_rows() {
	// The $name filter must not lift the bound: take 5 fits a cap of 5 however many rows match.
	let db = two_monitor_db();

	let (sub_id, lease, sub_service) = ephemeral_subscribe_with_params(
		&db,
		IdentityId::root(),
		"from app::checks | filter { monitor == $monitor } | take 5",
		monitor_param("a"),
		5,
	);

	let outcome = sub_service
		.hydrate(sub_id, IdentityId::root(), lease)
		.expect("take 5 bounds the snapshot, so a cap of 5 must hold however many rows match");

	assert_eq!(
		announced_ids(&outcome.batches),
		vec![58, 56, 54, 52, 50],
		"the snapshot must be the five newest matching rows, newest first, as the live window holds them"
	);
}

#[test]
fn hydrate_bounds_a_policy_scoped_param_filtered_take_by_its_limit() {
	// The injected $identity.id policy filter must not lift the take's bound.
	let db = TestDb::builder().running_clock().memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::checks { id: int32, monitor: utf8, owner: identityid }");
	db.admin("create user alice");
	db.admin("create user bob");
	db.admin("create session policy allow_ephemeral_subscribe { ephemeral_subscription: { filter { true } } }");
	db.admin("create table policy checks_owner on app::checks { from: { filter { owner == $identity.id } } }");
	let alice = lookup_identity(&db, "alice");
	let bob = lookup_identity(&db, "bob");

	let mut insert_stmt = String::from("INSERT app::checks [");
	for i in 0..90 {
		if i > 0 {
			insert_stmt.push(',');
		}
		let owner = if i % 3 == 0 {
			bob
		} else {
			alice
		};
		let monitor = if i % 2 == 0 {
			"a"
		} else {
			"b"
		};
		insert_stmt.push_str(&format!("{{id: {i}, monitor: '{monitor}', owner: cast('{owner}', identityid)}}"));
	}
	insert_stmt.push(']');
	db.command(&insert_stmt);

	let (sub_id, lease, sub_service) = ephemeral_subscribe_with_params(
		&db,
		alice,
		"from app::checks filter { monitor == $monitor } map { id, monitor } take 5",
		monitor_param("a"),
		5,
	);

	let outcome = sub_service
		.hydrate(sub_id, alice, lease)
		.expect("take 5 bounds the snapshot, so a cap of 5 must hold however many rows alice owns");

	assert_eq!(
		announced_ids(&outcome.batches),
		vec![88, 86, 82, 80, 76],
		"the snapshot must be alice's five newest monitor a rows; bob's 84 and 78 must never appear"
	);
}

#[test]
fn hydrate_refuses_an_identity_other_than_the_subscriber() {
	// a hydrate run as another identity must be refused, never seed or return a snapshot of the subscriber's flow.
	let db = TestDb::builder().running_clock().memory();
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::checks { id: int32, owner: identityid }");
	db.admin("create user alice");
	db.admin("create user bob");
	db.admin("create session policy allow_ephemeral_subscribe { ephemeral_subscription: { filter { true } } }");
	db.admin("create table policy checks_owner on app::checks { from: { filter { owner == $identity.id } } }");
	let alice = lookup_identity(&db, "alice");
	let bob = lookup_identity(&db, "bob");
	assert_ne!(alice, bob, "the test needs two distinct identities");
	db.command(&format!(
		"INSERT app::checks [{{id: 1, owner: cast('{alice}', identityid)}}, {{id: 2, owner: cast('{bob}', identityid)}}, \
		 {{id: 3, owner: cast('{alice}', identityid)}}, {{id: 4, owner: cast('{bob}', identityid)}}]"
	));

	let (sub_id, lease, sub_service) =
		ephemeral_subscribe_with_params(&db, alice, "from app::checks map { id }", Params::None, 50);

	match sub_service.hydrate(sub_id, bob, lease) {
		Err(HydrateError::EphemeralSubscriptionNotFound) => {}
		Ok(outcome) => panic!(
			"bob hydrated alice's subscription and received ids {:?}",
			announced_ids(&outcome.batches)
		),
		Err(other) => panic!("unexpected error: {other:?}"),
	}

	let (lease, _) = engine_lease_service(&db);
	let outcome = sub_service.hydrate(sub_id, alice, lease).expect("alice hydrates her own subscription");
	let mut ids = announced_ids(&outcome.batches);
	ids.sort_unstable();
	assert_eq!(ids, vec![1, 3], "alice's snapshot must hold exactly her rows");
}

#[test]
fn hydrate_cuts_a_larger_take_to_its_newest_rows() {
	// take 20 admits twenty matching rows, otherwise a larger take would lift the number of rows asked for.
	let db = two_monitor_db();

	let (sub_id, lease, sub_service) = ephemeral_subscribe_with_params(
		&db,
		IdentityId::root(),
		"from app::checks | filter { monitor == $monitor } | take 20",
		monitor_param("a"),
		10,
	);

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	assert_eq!(
		announced_ids(&outcome.batches),
		vec![58, 56, 54, 52, 50, 48, 46, 44, 42, 40],
		"the take admits twenty rows, hydrate must cut them to the ten newest"
	);
}

#[test]
fn hydrate_counts_rows_after_the_filter() {
	// Rows the filter drops must never count towards hydrate, otherwise the subscriber gets too few.
	let db = two_monitor_db();

	let (sub_id, lease, sub_service) = ephemeral_subscribe_with_params(
		&db,
		IdentityId::root(),
		"from app::checks | filter { monitor == $monitor }",
		monitor_param("a"),
		10,
	);

	let outcome = sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");

	assert_eq!(
		announced_ids(&outcome.batches),
		vec![58, 56, 54, 52, 50, 48, 46, 44, 42, 40],
		"ten matching rows must arrive, a count before the filter would give five"
	);
}

#[test]
fn a_live_match_after_a_param_filtered_hydration_evicts_the_oldest_hydrated_row() {
	// A window seeded from the snapshot must evict its oldest row on the next match and ignore a non-match.
	let db = two_monitor_db();

	let (sub_id, lease, sub_service) = ephemeral_subscribe_with_params(
		&db,
		IdentityId::root(),
		"from app::checks | filter { monitor == $monitor } | take 5",
		monitor_param("a"),
		5,
	);
	sub_service.hydrate(sub_id, IdentityId::root(), lease).expect("hydrate succeeds");
	drain_live(&db, sub_id);

	db.command("INSERT app::checks [{id: 60, monitor: 'a'}]");
	db.command("INSERT app::checks [{id: 61, monitor: 'b'}]");
	let live = drain_live(&db, sub_id);

	assert_eq!(ids_with_op(&live, ChangeOp::Insert), vec![60], "only the new monitor a row may enter the window");
	assert_eq!(ids_with_op(&live, ChangeOp::Leave), vec![50], "the oldest hydrated row must be the one evicted");
}

#[test]
fn hydrate_returns_ephemeral_subscription_not_found_for_unknown_id() {
	let db = TestDb::builder().running_clock().memory();

	let (lease, sub_service) = engine_lease_service(&db);

	let err = sub_service
		.hydrate(EphemeralSubscriptionId(99_999), IdentityId::root(), lease)
		.expect_err("expected EphemeralSubscriptionNotFound");

	match err {
		HydrateError::EphemeralSubscriptionNotFound => {}
		other => panic!("unexpected error: {:?}", other),
	}
}

fn result_set_column(result_set: &ResultSet, name: &str) -> Result<Option<ColumnValues>, ValueError> {
	column_values(&collect_rows(&result_set.layout, &result_set.rows)?, name)
}

struct RowBatch {
	columns: Vec<(String, FieldType, Vec<Value>)>,
	row_numbers: Vec<Value>,
	len: usize,
}

impl RowBatch {
	fn num_rows(&self) -> usize {
		self.len
	}
}

struct ColumnValues(Vec<Value>);

impl ColumnValues {
	fn get_value(&self, index: usize) -> Value {
		self.0[index].clone()
	}
}

fn collect_rows(layout: &RowLayout, rows: &[Row]) -> Result<RowBatch, ValueError> {
	let rownum = SystemColumn::RowNumbers.name();
	let row_numbers = match layout.position(rownum) {
		Some(_) => row_values(layout, rows, rownum),
		None => Vec::new(),
	};
	Ok(RowBatch {
		columns: typed_columns(layout, rows),
		row_numbers,
		len: rows.len(),
	})
}

fn column_values(batch: &RowBatch, name: &str) -> Result<Option<ColumnValues>, ValueError> {
	Ok(batch.columns
		.iter()
		.find(|(column, _, _)| column == name)
		.map(|(_, _, values)| ColumnValues(values.clone())))
}

fn row_numbers(batch: &RowBatch) -> Result<Vec<RowNumber>, ValueError> {
	if batch.row_numbers.iter().all(|value| matches!(value, Value::None { .. })) {
		return Ok(Vec::new());
	}
	Ok(batch.row_numbers
		.iter()
		.map(|value| match value {
			Value::Uint64(number) => RowNumber(*number),
			other => panic!("#rownum holds {other:?}"),
		})
		.collect())
}
