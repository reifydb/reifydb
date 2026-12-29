// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{path::Path, sync::Arc};

use reifydb::{SqliteConfig, WalMode};
use reifydb_codec::{key::encoded::EncodedKey, result_set::ResultSet};
use reifydb_engine::{
	flow_check::{FlowRegistrationCheck, FlowRegistrationCheckRef},
	lift::entry_changed_objects,
};
use reifydb_model::{
	common::CommitVersion,
	flow::dag::FlowDag,
	interface::{
		catalog::{
			flow::{FlowId, OperatorId},
			id::object::{TableId, ViewId},
			object::ObjectId,
		},
		flow::OperatorCapability,
	},
	key::operator::state::group::GroupId,
	operator_with::ApplyWith,
};
use reifydb_sdk::{
	error::SdkError,
	flow::operator::{
		OperatorMetadata, UnmanagedOperator,
		column::operator::OperatorColumn,
		context::{GuestContext, Target, Unmanaged},
		kind::{OperatorKind, UnmanagedKind},
		parameter::OperatorParameter,
		view::{ChangeView, ColumnsView, DiffView, RowView},
	},
	row,
};
use reifydb_store_operator::api::Checkpoints;
use reifydb_testing::{db::TestDb, prelude::*, tempdir::temp_dir};
use reifydb_transaction::transaction::admin::AdminTransaction;
use reifydb_value::{
	config::ExtensionParams,
	error::ValueError,
	value::{
		constraint::TypeConstraint,
		diff_type::DiffType,
		duration::Duration,
		value_type::{ValueType, scalar::ScalarType},
	},
};

const TIMEOUT: Duration = Duration::from_seconds_const(10);

const CHAIN: [&str; 3] = [
	"CREATE DEFERRED VIEW fu::a { id: int32, g: int32, v: int32 } AS { FROM fu::src | filter { v > 10 } }",
	"CREATE DEFERRED VIEW fu::b { g: int32, n: int64, total: int32 } AS { FROM fu::a | aggregate { n: math::count(id), total: math::sum(v) } by { g } }",
	"CREATE DEFERRED VIEW fu::c { g: int32, n: int64, total: int32 } AS { FROM fu::b | filter { total < 1000 } }",
];

struct AcceptAnyFlow;

impl FlowRegistrationCheck for AcceptAnyFlow {
	fn check(&self, _txn: &mut AdminTransaction, _dag: &FlowDag) -> Result<(), ValueError> {
		Ok(())
	}
}

fn open(path: &Path, flow: bool) -> TestDb {
	let builder = TestDb::builder().running_clock().with_wal(|wal| wal.mode(WalMode::default()));
	let builder = if flow {
		builder.with_flow(|f| f)
	} else {
		builder.without_flow().with_dependency::<FlowRegistrationCheckRef>(Arc::new(AcceptAnyFlow))
	};
	builder.sqlite(SqliteConfig::new(path))
}

fn stop_without_flow(db: &mut TestDb) {
	// A stop right after a write must not race that write's own release into the commit queue.
	let head = db.engine().current_version().expect("the current version after the last write");
	db.poll_until(|| (db.engine().commit_released() >= head).then_some(()), TIMEOUT)
		.expect("the last write was never released before the stop");
	db.stop();
}

fn catalog_id(db: &TestDb, system: &str, name: &str) -> u64 {
	let ids: Vec<u64> = db
		.query(&format!("FROM system::{system} FILTER {{ name == '{name}' }}"))
		.iter()
		.flat_map(|result_set| result_set.rows())
		.map(|row| row.get::<u64>("id").expect("the id column reads").expect("an id"))
		.collect();
	assert_eq!(ids.len(), 1, "'{name}' must name exactly one entry in system::{system}: {ids:?}");
	ids[0]
}

fn view_object(db: &TestDb, name: &str) -> ObjectId {
	ObjectId::View(ViewId(catalog_id(db, "views", name)))
}

fn table_object(db: &TestDb, name: &str) -> ObjectId {
	ObjectId::Table(TableId::persistent(catalog_id(db, "tables", name)))
}

fn checkpoint(db: &TestDb, view: &str) -> Option<CommitVersion> {
	let flow = FlowId(catalog_id(db, "flows", view));
	db.engine()
		.operator_state()
		.checkpoint_get(flow)
		.expect("the checkpoint lookup")
		.map(|checkpoint| checkpoint.version)
}

fn commits(db: &TestDb, object: ObjectId) -> Vec<CommitVersion> {
	db.commit_history()
		.iter()
		.filter(|entry| entry_changed_objects(entry).contains(&object))
		.map(|entry| entry.version.commit)
		.collect()
}

fn groups(result_sets: &[ResultSet]) -> Vec<(i32, i64, i32)> {
	let mut groups: Vec<(i32, i64, i32)> = result_sets
		.iter()
		.flat_map(|result_set| result_set.rows())
		.map(|row| {
			(
				row.get::<i32>("g").unwrap().unwrap(),
				row.get::<i64>("n").unwrap().unwrap(),
				row.get::<i32>("total").unwrap().unwrap(),
			)
		})
		.collect();
	groups.sort();
	groups
}

fn await_groups(db: &TestDb, view: &str, want: &[(i32, i64, i32)], step: &str) {
	let got = db.await_value(want.to_vec(), TIMEOUT, || groups(&db.query(&format!("FROM {view}"))));
	assert_eq!(got, want, "{view} is wrong {step}");
}

fn fresh_chain(path: &Path) {
	// Creating the chain with no flow running makes the next life bootstrap every member from a backfill.
	let mut db = open(path, false);
	db.admin("CREATE NAMESPACE fu");
	db.admin("CREATE TABLE fu::src { id: int32, g: int32, v: int32 }");
	db.command("INSERT fu::src [{ id: 1, g: 1, v: 5 }, { id: 2, g: 1, v: 20 }, { id: 3, g: 2, v: 30 }]");
	for create in CHAIN {
		db.admin(create);
	}
	stop_without_flow(&mut db);
}

fn follows_the_source(db: &TestDb, step: &str) {
	for (rql, want) in [
		("INSERT fu::src [{ id: 4, g: 2, v: 40 }]", vec![(1, 1, 20), (2, 2, 70)]),
		("UPDATE fu::src { v: 50 } FILTER { id == 1 }", vec![(1, 2, 70), (2, 2, 70)]),
		("DELETE fu::src FILTER { id == 3 }", vec![(1, 2, 70), (2, 1, 40)]),
		("UPDATE fu::src { v: 2000 } FILTER { id == 4 }", vec![(1, 2, 70)]),
	] {
		db.command(rql);
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(db, "fu::c", &want, &format!("{step} after: {rql}"));
	}
}

#[test]
fn a_fresh_database_backfills_a_unit_as_one() {
	// Unfused, every member backfills in its own commit; a unit must write the whole chain in one.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_backfill.reifydb");
		fresh_chain(&path);
		let mut db = open(&path, true);
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(&db, "fu::c", &[(1, 1, 20), (2, 1, 30)], "after the bootstrap backfill");
		let head = checkpoint(&db, "a");
		assert!(head.is_some(), "the head must hold a checkpoint after its backfill");
		for member in ["b", "c"] {
			assert_eq!(checkpoint(&db, member), head, "member {member} must share the head's checkpoint");
		}
		let backfills: Vec<Vec<CommitVersion>> =
			["a", "b", "c"].iter().map(|view| commits(&db, view_object(&db, view))).collect();
		assert_eq!(backfills[0].len(), 1, "the head must write its backfill in one commit: {backfills:?}");
		assert!(
			backfills.iter().all(|commits| commits == &backfills[0]),
			"every member must backfill in the head's commit: {backfills:?}"
		);
		db.stop();
		Ok(())
	})
	.unwrap();
}

fn units(db: &TestDb) -> Vec<(u64, u64)> {
	let mut units: Vec<(u64, u64)> = db
		.query("FROM system::flow::units")
		.iter()
		.flat_map(|result_set| result_set.rows())
		.map(|row| {
			let flow = row.get::<u64>("flow_id").expect("the flow_id column reads").expect("a flow id");
			let unit = row.get::<u64>("unit").expect("the unit column reads").expect("a unit");
			(flow, unit)
		})
		.collect();
	units.sort_unstable();
	units
}

fn await_units(db: &TestDb, member: u64, head: u64) -> Vec<(u64, u64)> {
	db.poll_until(
		|| {
			let units = units(db);
			units.contains(&(member, head)).then_some(units)
		},
		TIMEOUT,
	)
	.expect("the reopened engine never registered the member under its head")
}

#[test]
fn the_flow_units_table_lists_every_member_under_its_head_and_no_unfused_flow() {
	// A table that misses a member or lists a lone flow reports fusion that did not run.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_units_table.reifydb");
		{
			let mut db = open(&path, false);
			db.admin("CREATE NAMESPACE fu");
			db.admin("CREATE TABLE fu::src { id: int32, g: int32, v: int32 }");
			for create in CHAIN {
				db.admin(create);
			}
			db.admin(
				"CREATE DEFERRED VIEW fu::side { id: int32, g: int32, v: int32 } AS { FROM fu::src | filter { v > 100 } }",
			);
			stop_without_flow(&mut db);
		}
		let mut db = open(&path, true);
		db.await_all_flows_advancing(TIMEOUT);
		let head = catalog_id(&db, "flows", "a");
		let mut want: Vec<(u64, u64)> =
			["a", "b", "c"].iter().map(|flow| (catalog_id(&db, "flows", flow), head)).collect();
		want.sort_unstable();
		assert_eq!(units(&db), want, "the unit table must list a, b and c under a, and never side");
		db.stop();
		Ok(())
	})
	.unwrap();
}

struct SymIdRow {
	id: i32,
	sym: i64,
}

row!(SymIdRow {
	id: i32,
	sym: i64
});

struct SymIds;

impl OperatorMetadata for SymIds {
	const NAME: &'static str = "sym_ids";
	const VERSION: &'static str = "0.0.1";
	const DESCRIPTION: &'static str = "test-only operator that reads sym as a dictionary id";
	const PARAMETERS: &'static [OperatorParameter] = &[];
	const INPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "id",
			type_constraint: TypeConstraint::of(ValueType::Int32),
			description: "row id",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "sym",
			type_constraint: TypeConstraint::of(ValueType::DictionaryId(ScalarType::Utf8)),
			description: "the symbol as its dictionary entry id",
			dictionary_of: None,
		},
	];
	const OUTPUT_COLUMNS: &'static [OperatorColumn] = &[
		OperatorColumn {
			name: "id",
			type_constraint: TypeConstraint::of(ValueType::Int32),
			description: "row id",
			dictionary_of: None,
		},
		OperatorColumn {
			name: "sym",
			type_constraint: TypeConstraint::of(ValueType::Int64),
			description: "the dictionary entry id read from the input",
			dictionary_of: None,
		},
	];
	const CAPABILITIES: &'static [OperatorCapability] = OperatorCapability::STANDARD;
}

impl OperatorKind for SymIds {
	type Kind = UnmanagedKind;
}

impl UnmanagedOperator for SymIds {
	const UNMANAGED_BECAUSE: &'static str = "test operator";
	fn create(_operator_id: OperatorId, _params: &ExtensionParams, _with: &ApplyWith) -> Result<Self, SdkError> {
		Ok(SymIds)
	}

	fn apply(&mut self, ctx: &mut impl GuestContext<Unmanaged>, change: impl ChangeView) -> Result<(), SdkError> {
		// Reading the id is the read that fails when the input carries the symbol text instead of its entry id.
		for i in 0..change.diff_count() {
			let Some(diff) = change.diff(i) else {
				continue;
			};
			if !matches!(diff.kind(), DiffType::Insert) {
				continue;
			}
			let Some(post) = diff.post() else {
				continue;
			};
			for r in 0..post.row_count() {
				let row = post.row(r).expect("row");
				let id = row.i32("id")?.expect("id");
				let sym = row.dictionary_id("sym")?.expect("a sym entry id").to_u128() as i64;
				let key = EncodedKey::new(id.to_be_bytes());
				let (row_number, _) =
					ctx.get_or_create_row_numbers(GroupId::of(&key), &[key])?.remove(0);
				ctx.emit_insert(
					Target::All,
					&[SymIdRow {
						id,
						sym,
					}],
					&[row_number],
					&vec![ctx.batch_time(); (&[row_number]).len()],
				)?;
			}
		}
		Ok(())
	}
}

fn open_with_sym_ids(path: &Path) -> TestDb {
	TestDb::builder()
		.running_clock()
		.with_wal(|wal| wal.mode(WalMode::default()))
		.with_flow(|f| f.register_operator::<SymIds>())
		.sqlite(SqliteConfig::new(path))
}

fn sym_ids(db: &TestDb) -> Vec<(i32, i64)> {
	let mut rows: Vec<(i32, i64)> = db
		.query("FROM fu::b")
		.iter()
		.flat_map(|result_set| result_set.rows())
		.map(|row| (row.get::<i32>("id").unwrap().unwrap(), row.get::<i64>("sym").unwrap().unwrap()))
		.collect();
	rows.sort();
	rows
}

#[test]
fn a_fused_child_reads_a_dictionary_column_its_parent_got_as_text_as_entry_ids() {
	// A fused child fed the parent's text where an unfused child gets entry ids fails every id read of that column.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_dictionary_ids.reifydb");
		{
			let mut db = open_with_sym_ids(&path);
			db.admin("CREATE NAMESPACE fu");
			db.admin("CREATE DICTIONARY fu::syms FOR utf8 AS uint32");
			db.admin("CREATE TABLE fu::src { id: int32, sym: utf8 }");
			db.admin(
				"CREATE DEFERRED VIEW fu::a { id: int32, sym: utf8 with { dictionary: fu::syms } } AS { FROM fu::src }",
			);
			db.admin(
				"CREATE DEFERRED VIEW fu::b { id: int32, sym: int64 } AS { FROM fu::a | APPLY sym_ids{} }",
			);
			db.command("INSERT fu::src [{ id: 1, sym: 'red' }, { id: 2, sym: 'green' }]");
			db.await_all_flows_advancing(TIMEOUT);
			db.stop();
		}
		let mut db = open_with_sym_ids(&path);
		let head = catalog_id(&db, "flows", "a");
		let b = catalog_id(&db, "flows", "b");
		let units = await_units(&db, b, head);
		assert!(
			units.contains(&(b, head)),
			"b must run fused under a for this test to mean anything: {units:?}"
		);
		db.await_all_flows_advancing(TIMEOUT);
		db.command("INSERT fu::src [{ id: 3, sym: 'red' }]");
		db.await_all_flows_advancing(TIMEOUT);
		let rows = sym_ids(&db);
		assert_eq!(
			rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(),
			vec![1, 2, 3],
			"every row reaches b: {rows:?}"
		);
		assert_eq!(rows[0].1, rows[2].1, "both red rows must carry one entry id: {rows:?}");
		assert_ne!(rows[0].1, rows[1].1, "red and green must carry different entry ids: {rows:?}");
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_fused_child_of_a_series_view_reads_its_dictionary_column_as_entry_ids() {
	// A series sink emits its own coerced batch, so a child fed it without the id lookup fails every id read.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_series_dictionary_ids.reifydb");
		{
			let mut db = open_with_sym_ids(&path);
			db.admin("CREATE NAMESPACE fu");
			db.admin("CREATE DICTIONARY fu::syms FOR utf8 AS uint32");
			db.admin("CREATE TABLE fu::src { id: int32, sym: utf8 }");
			db.admin(
				"CREATE DEFERRED SERIES VIEW fu::a { id: int32, sym: utf8 with { dictionary: fu::syms } } WITH { key: id } AS { FROM fu::src }",
			);
			db.admin("CREATE DEFERRED VIEW fu::b { id: int32, sym: int64 } AS { FROM fu::a | APPLY sym_ids{} }");
			db.command("INSERT fu::src [{ id: 1, sym: 'red' }, { id: 2, sym: 'green' }]");
			db.await_all_flows_advancing(TIMEOUT);
			db.stop();
		}
		let mut db = open_with_sym_ids(&path);
		let head = catalog_id(&db, "flows", "a");
		let b = catalog_id(&db, "flows", "b");
		let units = await_units(&db, b, head);
		assert!(
			units.contains(&(b, head)),
			"b must run fused under the series view a for this test to mean anything: {units:?}"
		);
		db.await_all_flows_advancing(TIMEOUT);
		db.command("INSERT fu::src [{ id: 3, sym: 'red' }]");
		db.await_all_flows_advancing(TIMEOUT);
		let rows = sym_ids(&db);
		assert_eq!(rows.iter().map(|(id, _)| *id).collect::<Vec<_>>(), vec![1, 2, 3], "every row reaches b: {rows:?}");
		assert_eq!(rows[0].1, rows[2].1, "both red rows must carry one entry id: {rows:?}");
		assert_ne!(rows[0].1, rows[1].1, "red and green must carry different entry ids: {rows:?}");
		db.stop();
		Ok(())
	})
	.unwrap();
}

fn ids(db: &TestDb, flows: &[&str]) -> Vec<u64> {
	flows.iter().map(|flow| catalog_id(db, "flows", flow)).collect()
}

fn under(db: &TestDb, head: &str, flows: &[&str]) -> Vec<(u64, u64)> {
	let head = catalog_id(db, "flows", head);
	let mut want: Vec<(u64, u64)> = ids(db, flows).into_iter().map(|flow| (flow, head)).collect();
	want.sort_unstable();
	want
}

#[test]
fn dropping_a_fused_member_leaves_its_siblings_running() {
	// A unit that keeps running a dropped member writes into a view that no longer exists and stalls its siblings.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_drop_member.reifydb");
		fresh_chain(&path);
		let mut db = open(&path, true);
		db.await_all_flows_advancing(TIMEOUT);
		assert_eq!(units(&db), under(&db, "a", &["a", "b", "c"]), "the chain must start fused");
		let (a, b) = (ids(&db, &["a"])[0], ids(&db, &["b"])[0]);

		db.admin("DROP VIEW fu::c");
		let mut want = vec![(a, a), (b, a)];
		want.sort_unstable();
		let got = db.await_value(want.clone(), TIMEOUT, || units(&db));
		assert_eq!(got, want, "the re-formed unit must list a and b under a, and no longer c");

		db.command("INSERT fu::src [{ id: 4, g: 2, v: 40 }]");
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(&db, "fu::b", &[(1, 1, 20), (2, 2, 70)], "after a write that follows the drop");
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn dropping_every_member_of_a_unit_leaves_its_head_running_alone() {
	// A head left with no members must run as a plain flow, or the unit table keeps reporting fusion that is gone.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_drop_all_members.reifydb");
		fresh_chain(&path);
		let mut db = open(&path, true);
		db.await_all_flows_advancing(TIMEOUT);
		assert_eq!(units(&db), under(&db, "a", &["a", "b", "c"]), "the chain must start fused");

		db.admin("DROP VIEW fu::c");
		let a = ids(&db, &["a"])[0];
		let b = ids(&db, &["b"])[0];
		db.await_value(vec![(a, a), (b, a)], TIMEOUT, || units(&db));
		db.admin("DROP VIEW fu::b");
		let got = db.await_value(Vec::new(), TIMEOUT, || units(&db));
		assert_eq!(got, Vec::new(), "a lone head is no unit, so the table must list nothing");

		db.command("INSERT fu::src [{ id: 4, g: 2, v: 40 }]");
		db.await_all_flows_advancing(TIMEOUT);
		db.await_row_count_advancing("FROM fu::a", 3, TIMEOUT);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_view_created_at_runtime_joins_its_parents_unit() {
	// A view created at runtime that never joins keeps a commit per hop until the next restart.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_runtime_join.reifydb");
		fresh_chain(&path);
		let mut db = open(&path, true);
		db.await_all_flows_advancing(TIMEOUT);
		db.admin(
			"CREATE DEFERRED VIEW fu::d { g: int32, n: int64, total: int32 } AS { FROM fu::c | filter { n > 0 } }",
		);
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(&db, "fu::d", &[(1, 1, 20), (2, 1, 30)], "after its backfill");
		let want = under(&db, "a", &["a", "b", "c", "d"]);
		let got = db
			.poll_until_advancing(|| Some(units(&db)).filter(|got| *got == want), TIMEOUT)
			.unwrap_or_else(|| units(&db));
		assert_eq!(got, want, "d must join a's unit without a restart");

		db.command("INSERT fu::src [{ id: 4, g: 2, v: 40 }]");
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(&db, "fu::d", &[(1, 1, 20), (2, 2, 70)], "after a write that follows the join");
		let head = commits(&db, view_object(&db, "a"));
		let joined = commits(&db, view_object(&db, "d"));
		assert_eq!(
			head.last(),
			joined.last(),
			"the joined member must land in the head's commit: a {head:?}, d {joined:?}"
		);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_view_created_at_runtime_on_a_middle_member_reads_it_and_the_unit_stays_whole_at_the_next_restart() {
	// A middle member read by a new flow must still publish its view, or the new reader sees nothing.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_middle_reader.reifydb");
		fresh_chain(&path);
		{
			let mut db = open(&path, true);
			db.await_all_flows_advancing(TIMEOUT);
			assert_eq!(units(&db), under(&db, "a", &["a", "b", "c"]), "the chain must start fused");
			db.admin(
				"CREATE DEFERRED VIEW fu::side { g: int32, n: int64, total: int32 } AS { FROM fu::b | filter { n > 0 } }",
			);
			db.await_all_flows_advancing(TIMEOUT);
			await_groups(&db, "fu::side", &[(1, 1, 20), (2, 1, 30)], "after its backfill");
			db.command("INSERT fu::src [{ id: 4, g: 2, v: 40 }]");
			db.await_all_flows_advancing(TIMEOUT);
			await_groups(
				&db,
				"fu::side",
				&[(1, 1, 20), (2, 2, 70)],
				"after a write through the running unit",
			);
			await_groups(&db, "fu::c", &[(1, 1, 20), (2, 2, 70)], "after a write through the running unit");
			db.stop();
		}
		let mut db = open(&path, true);
		let want = under(&db, "a", &["a", "b", "c"]);
		let got = db.await_value(want.clone(), TIMEOUT, || units(&db));
		assert_eq!(got, want, "a unit that ran fused must come back whole, or c applies old deletes twice");
		db.await_all_flows_advancing(TIMEOUT);
		db.command("INSERT fu::src [{ id: 5, g: 1, v: 30 }]");
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(&db, "fu::side", &[(1, 2, 50), (2, 2, 70)], "after the restart and a write");
		await_groups(&db, "fu::c", &[(1, 2, 50), (2, 2, 70)], "after the restart and a write");
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_quiet_fused_member_follows_its_head_past_writes_the_unit_does_not_read() {
	// A member left behind holds the lowest saved position, so the commit queue must keep every later commit.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_quiet_member.reifydb");
		fresh_chain(&path);
		let mut db = open(&path, true);
		db.await_all_flows_advancing(TIMEOUT);
		db.admin("CREATE TABLE fu::other { id: int32 }");
		for id in 0..20 {
			db.command(&format!("INSERT fu::other [{{ id: {id} }}]"));
		}
		let written = db.engine().current_version().expect("the current version after the unrelated writes");
		db.poll_until_advancing(|| checkpoint(&db, "a").filter(|at| *at >= written), TIMEOUT)
			.expect("the quiet head never saved a position past the unrelated writes");
		for member in ["b", "c"] {
			let at = checkpoint(&db, member);
			assert!(
				at >= Some(written),
				"member {member} is saved at {at:?}, behind the unrelated writes through {written:?} its head has passed"
			);
		}
		let lowest = db.engine().operator_state().lowest_checkpoint().expect("the lowest checkpoint lookup");
		assert!(
			lowest >= Some(written),
			"the lowest saved position {lowest:?} must pass {written:?}, otherwise the commit queue frees nothing"
		);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_deferred_chain_follows_the_source_when_fused() {
	// A fused child that is also routed its parent's change stream counts every source row twice.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_follows.reifydb");
		fresh_chain(&path);
		{
			let mut db = open(&path, true);
			db.await_all_flows_advancing(TIMEOUT);
			follows_the_source(&db, "in the first fused life");
			db.stop();
		}
		let mut db = open(&path, true);
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(&db, "fu::c", &[(1, 2, 70)], "after a restart that resumes the unit");
		db.command("INSERT fu::src [{ id: 5, g: 3, v: 11 }]");
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(&db, "fu::c", &[(1, 2, 70), (3, 1, 11)], "after a restart and a new write");
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_chain_of_three_deferred_views_commits_once_per_source_version() {
	// Unfused, every hop commits at its own version; fused, one source write lands in exactly one commit.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_one_commit.reifydb");
		fresh_chain(&path);
		let mut db = open(&path, true);
		db.await_all_flows_advancing(TIMEOUT);
		let views = ["a", "b", "c"].map(|view| view_object(&db, view));
		let before = views.map(|view| commits(&db, view).len());
		db.command("INSERT fu::src [{ id: 4, g: 2, v: 40 }]");
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(&db, "fu::c", &[(1, 1, 20), (2, 2, 70)], "after the write");
		let fresh: Vec<Vec<CommitVersion>> =
			views.iter().zip(before).map(|(view, before)| commits(&db, *view)[before..].to_vec()).collect();
		assert_eq!(fresh[0].len(), 1, "the head must commit the write once: {fresh:?}");
		assert!(
			fresh.iter().all(|commits| commits == &fresh[0]),
			"every member must land in the head's commit: {fresh:?}"
		);
		assert!(
			commits(&db, table_object(&db, "src")).iter().all(|source| !fresh[0].contains(source)),
			"the unit commit must be its own commit, not the source write"
		);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn dictionary_columns_reach_a_fused_child_as_they_reach_an_unfused_child() {
	// An unfused child sees the parent's dictionary ids decoded to text; a fused child fed ids would filter and
	// show ids.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_dictionary.reifydb");
		{
			let mut db = open(&path, false);
			db.admin("CREATE NAMESPACE fu");
			db.admin("CREATE DICTIONARY fu::syms FOR utf8 AS uint32");
			db.admin("CREATE TABLE fu::src { id: int32, sym: utf8 with { dictionary: fu::syms } }");
			db.admin(
				"CREATE DEFERRED VIEW fu::a { id: int32, sym: utf8 with { dictionary: fu::syms } } AS { FROM fu::src }",
			);
			db.admin(
				"CREATE DEFERRED VIEW fu::b { id: int32, sym: utf8 } AS { FROM fu::a | filter { sym != 'green' } }",
			);
			db.command("INSERT fu::src [{ id: 1, sym: 'red' }, { id: 2, sym: 'green' }]");
			stop_without_flow(&mut db);
		}
		let mut db = open(&path, true);
		let syms = || -> Vec<(i32, String)> {
			let mut syms: Vec<(i32, String)> = db
				.query("FROM fu::b")
				.iter()
				.flat_map(|result_set| result_set.rows())
				.map(|row| {
					(
						row.get::<i32>("id").unwrap().unwrap(),
						row.get::<String>("sym").unwrap().unwrap(),
					)
				})
				.collect();
			syms.sort();
			syms
		};
		db.await_all_flows_advancing(TIMEOUT);
		for (rql, want) in [
			("INSERT fu::src [{ id: 3, sym: 'blue' }]", vec![(1, "red"), (3, "blue")]),
			("UPDATE fu::src { sym: 'green' } FILTER { id == 1 }", vec![(3, "blue")]),
			("UPDATE fu::src { sym: 'red' } FILTER { id == 2 }", vec![(2, "red"), (3, "blue")]),
			("DELETE fu::src FILTER { id == 3 }", vec![(2, "red")]),
		] {
			db.command(rql);
			db.await_all_flows_advancing(TIMEOUT);
			let want: Vec<(i32, String)> =
				want.into_iter().map(|(id, sym)| (id, sym.to_string())).collect();
			assert_eq!(db.await_value(want.clone(), TIMEOUT, syms), want, "fu::b after: {rql}");
		}
		let (a, b) = (view_object(&db, "a"), view_object(&db, "b"));
		assert_eq!(commits(&db, a), commits(&db, b), "precondition: fu::b must run fused with fu::a");
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_chain_built_unfused_fuses_on_the_next_restart() {
	// A member caught up with its parent must join the unit, or a database built before fusion never fuses.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_upgrade.reifydb");
		{
			let mut db = open(&path, true);
			db.admin("CREATE NAMESPACE fu");
			db.admin("CREATE TABLE fu::src { id: int32, g: int32, v: int32 }");
			for create in CHAIN {
				db.admin(create);
			}
			db.command(
				"INSERT fu::src [{ id: 1, g: 1, v: 5 }, { id: 2, g: 1, v: 20 }, { id: 3, g: 2, v: 30 }]",
			);
			db.await_all_flows_advancing(TIMEOUT);
			await_groups(&db, "fu::c", &[(1, 1, 20), (2, 1, 30)], "in the unfused first life");
			db.stop();
		}
		{
			// A reader's checkpoint counts source versions, so a member above the head's has applied all
			// the parent wrote.
			let mut db = open(&path, false);
			let head = checkpoint(&db, "a").expect("precondition: the head must hold a checkpoint");
			// A member can already sit past head + 1, and a checkpoint set below it fails as a backward
			// move.
			let raised = CommitVersion(head.0 + 1);
			for member in ["b", "c"] {
				let flow = FlowId(catalog_id(&db, "flows", member));
				let at = checkpoint(&db, member).map_or(raised, |at| at.max(raised));
				db.engine()
					.operator_state()
					.checkpoint_set(flow, checkpoint_at(at.0))
					.expect("raise the checkpoint");
			}
			stop_without_flow(&mut db);
		}
		let mut db = open(&path, true);
		db.await_all_flows_advancing(TIMEOUT);
		let want = under(&db, "a", &["a", "b", "c"]);
		let got = db.await_value(want.clone(), TIMEOUT, || units(&db));
		assert_eq!(got, want, "a chain that ran unfused must join its unit after the restart");
		let views = ["a", "b", "c"].map(|view| view_object(&db, view));
		let before = views.map(|view| commits(&db, view).len());
		db.command("INSERT fu::src [{ id: 4, g: 2, v: 40 }]");
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(&db, "fu::c", &[(1, 1, 20), (2, 2, 70)], "after the restart and a write");
		let fresh: Vec<Vec<CommitVersion>> =
			views.iter().zip(before).map(|(view, before)| commits(&db, *view)[before..].to_vec()).collect();
		assert_eq!(fresh[0].len(), 1, "the head must commit the write once: {fresh:?}");
		assert!(
			fresh.iter().all(|commits| commits == &fresh[0]),
			"every member must land in the head's commit: {fresh:?}"
		);
		db.stop();
		Ok(())
	})
	.unwrap();
}

#[test]
fn a_member_behind_its_head_restarts_unfused_and_catches_up() {
	// A member fused while behind its head is fed only what the head emits from then on and never gets the gap.
	temp_dir(|dir| {
		let path = dir.join("fused_chain_member_behind.reifydb");
		{
			let mut db = open(&path, true);
			db.admin("CREATE NAMESPACE fu");
			db.admin("CREATE TABLE fu::src { id: int32, g: int32, v: int32 }");
			db.admin(CHAIN[0]);
			db.command(
				"INSERT fu::src [{ id: 1, g: 1, v: 5 }, { id: 2, g: 1, v: 20 }, { id: 3, g: 2, v: 30 }]",
			);
			db.await_all_flows_advancing(TIMEOUT);
			assert!(checkpoint(&db, "a").is_some(), "precondition: the head must hold a checkpoint");
			db.stop();
		}
		{
			let mut db = open(&path, false);
			db.admin(CHAIN[1]);
			assert_eq!(
				checkpoint(&db, "b"),
				None,
				"precondition: b created with no flow running holds no checkpoint"
			);
			stop_without_flow(&mut db);
		}
		let mut db = open(&path, true);
		let b = catalog_id(&db, "flows", "b");
		assert!(
			!units(&db).iter().any(|(flow, _)| *flow == b),
			"b starts behind a, so it must not be fused at bootstrap: {:?}",
			units(&db)
		);
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(&db, "fu::b", &[(1, 1, 20), (2, 1, 30)], "after b caught up on its own");
		db.command("INSERT fu::src [{ id: 4, g: 2, v: 40 }]");
		db.await_all_flows_advancing(TIMEOUT);
		await_groups(&db, "fu::b", &[(1, 1, 20), (2, 2, 70)], "after a write that follows the catch-up");
		db.stop();
		Ok(())
	})
	.unwrap();
}

fn checkpoint_at(version: u64) -> reifydb_core::interface::operator::FlowCheckpoint {
	reifydb_core::interface::operator::FlowCheckpoint {
		version: CommitVersion(version),
		lsn: reifydb_wal::lsn::Lsn::new(version + 1_000),
		head: None,
	}
}
