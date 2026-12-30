// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{SqliteConfig, Value, WalMode};
use reifydb_engine_api::lift::entry_changed_objects;
use reifydb_model::{
	common::{ChangeVersion, SourceVersion},
	interface::catalog::{
		id::object::{TableId, ViewId},
		object::ObjectId,
	},
};
use reifydb_testing::{db::TestDb, flow::rows::typed_columns, prelude::*};
use reifydb_value::value::duration::Duration;

use crate::layers::layer_sources;

const SETTLE: Duration = Duration::from_seconds_const(10);
const LIVE_ROUNDS: usize = 50;

fn memory_db() -> TestDb {
	let mut db = TestDb::builder().running_clock().with_flow(|f| f).memory();
	db.hold_commits();
	db
}

fn sqlite_db(config: &SqliteConfig) -> TestDb {
	TestDb::builder()
		.running_clock()
		.with_wal(|wal| wal.mode(WalMode::default()))
		.with_flow(|f| f)
		.sqlite(config.clone())
}

fn sqlite_db_without_flow(config: &SqliteConfig) -> TestDb {
	TestDb::builder()
		.running_clock()
		.with_wal(|wal| wal.mode(WalMode::default()))
		.without_flow()
		.sqlite(config.clone())
}

fn create_tables(db: &TestDb) {
	db.admin("CREATE NAMESPACE app");
	db.admin("CREATE TABLE app::level { pool: utf8, px: int64 }");
	db.admin("CREATE TABLE app::snap { pool: utf8 }");
}

fn create_curve(db: &TestDb) {
	db.admin(
		"CREATE DEFERRED VIEW app::curve { pool: utf8, usd: int64 } AS { FROM app::level MAP { pool, usd: px * 2 } }",
	);
}

fn create_second_hop(db: &TestDb) {
	db.admin(
		"CREATE DEFERRED VIEW app::curve2 { pool: utf8, usd: int64 } AS { FROM app::curve MAP { pool, usd } }",
	);
}

fn create_cost(db: &TestDb, curve: &str) {
	db.admin(&format!("CREATE DEFERRED VIEW app::cost {{ pool: utf8, usd: int64 }} AS {{ \
		 FROM app::snap \
		 INNER JOIN {{ FROM app::{curve} }} AS c USING (pool, c.pool) WITH {{ emit: false, latest: true }} \
		 MAP {{ pool, usd: c_usd }} }}"));
}

fn create_left_cost(db: &TestDb) {
	db.admin("CREATE DEFERRED VIEW app::cost { pool: utf8, usd: Option(int64) } AS { \
		 FROM app::snap \
		 LEFT JOIN { FROM app::curve } AS c USING (pool, c.pool) WITH { emit: false, latest: true } \
		 MAP { pool, usd: c_usd } }");
}

fn create_head(db: &TestDb) {
	db.admin("CREATE DEFERRED VIEW app::head { pool: utf8 } AS { FROM app::snap MAP { pool } }");
}

fn create_depth(db: &TestDb) {
	db.admin(
		"CREATE DEFERRED VIEW app::depth { pool: utf8, qty: int64 } AS { FROM app::level MAP { pool, qty: px } }",
	);
}

fn create_diamond_cost(db: &TestDb) {
	db.admin("CREATE DEFERRED VIEW app::cost { pool: utf8, usd: int64 } AS { \
		 FROM app::depth \
		 INNER JOIN { FROM app::curve } AS c USING (pool, c.pool) WITH { emit: false, latest: true } \
		 MAP { pool, usd: c_usd } }");
}

fn insert_rung(db: &TestDb, pool: &str, px: i64) {
	db.command(&format!("INSERT app::level [{{ pool: '{pool}', px: {px} }}]"));
}

fn insert_header(db: &TestDb, pool: &str) {
	db.command(&format!("INSERT app::snap [{{ pool: '{pool}' }}]"));
}

fn assert_curve_rows(db: &TestDb, want: usize) {
	assert_eq!(
		db.row_count("FROM app::curve"),
		want,
		"the curve view itself is incomplete, so a wrong cost says nothing about ordering across the hop"
	);
}

fn cost_rows(db: &TestDb) -> Vec<(String, Option<i64>)> {
	let mut rows = Vec::new();
	for result_set in db.query("FROM app::cost") {
		let pools = typed_columns(&result_set.layout, &result_set.rows)
			.into_iter()
			.find(|(column, _, _)| column == "pool")
			.map(|(_, _, values)| values)
			.expect("cost must expose a pool column");
		let usds = typed_columns(&result_set.layout, &result_set.rows)
			.into_iter()
			.find(|(column, _, _)| column == "usd")
			.map(|(_, _, values)| values)
			.expect("cost must expose a usd column");
		for row in 0..pools.len() {
			let pool = match pools[row].clone() {
				Value::Utf8(pool) => pool,
				other => panic!("pool must be utf8, got {other:?}"),
			};
			let usd = match usds[row].clone() {
				Value::Int64(usd) => Some(usd),
				Value::None {
					..
				} => None,
				other => panic!("usd must be int64 or none, got {other:?}"),
			};
			rows.push((pool, usd));
		}
	}
	rows.sort();
	rows
}

fn paired(pool: &str, usd: i64) -> (String, Option<i64>) {
	(pool.to_string(), Some(usd))
}

fn catalog_id(db: &TestDb, system: &str, name: &str) -> u64 {
	let result_sets = db.query(&format!("FROM system::{system} FILTER {{ name == '{name}' }}"));
	let result_set = result_sets.first().expect("system catalog result set");
	let ids = typed_columns(&result_set.layout, &result_set.rows)
		.into_iter()
		.find(|(column, _, _)| column == "id")
		.map(|(_, _, values)| values)
		.expect("system catalog must expose an id column");
	assert_eq!(ids.len(), 1, "'{name}' must name exactly one entry in system::{system}");
	match ids[0].clone() {
		Value::Uint64(id) => id,
		other => panic!("'{name}' has no numeric id in system::{system}, got {other:?}"),
	}
}

fn level_table(db: &TestDb) -> ObjectId {
	ObjectId::Table(TableId::persistent(catalog_id(db, "tables", "level")))
}

fn view(db: &TestDb, name: &str) -> ObjectId {
	ObjectId::View(ViewId(catalog_id(db, "views", name)))
}

fn stamps(db: &TestDb, object: ObjectId) -> Vec<ChangeVersion> {
	db.commit_history()
		.iter()
		.filter(|entry| entry_changed_objects(entry).contains(&object))
		.map(|entry| entry.version)
		.collect()
}

fn await_level_commits(db: &TestDb, want: usize) -> Vec<ChangeVersion> {
	let level = level_table(db);
	db.poll_until(
		|| {
			let got = stamps(db, level);
			(got.len() == want).then_some(got)
		},
		SETTLE,
	)
	.expect("the level commits never reached the commit stream, so a replay would not see them together")
}

fn create_curve_and_cost(db: &TestDb) {
	db.admin(
		"CREATE DEFERRED VIEW app::curve { pool: utf8, usd: int64 } AS { FROM app::level MAP { pool, usd: px * 2 } }; \
		 CREATE DEFERRED VIEW app::cost { pool: utf8, usd: int64 } AS { \
		 FROM app::snap \
		 INNER JOIN { FROM app::curve } AS c USING (pool, c.pool) WITH { emit: false, latest: true } \
		 MAP { pool, usd: c_usd } }",
	);
}

#[test]
fn a_header_after_the_curve_has_its_rows_pairs_with_them() {
	// Without this passing, a red sibling could be failing on the fixture rather than on order.
	let db = memory_db();
	create_tables(&db);
	create_curve(&db);
	create_cost(&db, "curve");

	insert_rung(&db, "a", 10);
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 1);
	insert_header(&db, "a");
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(cost_rows(&db), vec![paired("a", 20)]);
}

#[test]
fn rungs_and_header_in_one_commit_pair_through_the_view_hop() {
	// A view row stamped with the header's own version must go first, otherwise a same-commit header never pairs.
	let db = memory_db();
	create_tables(&db);
	create_curve(&db);
	create_cost(&db, "curve");

	db.command("INSERT app::level [{ pool: 'a', px: 10 }]; INSERT app::snap [{ pool: 'a' }]");
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 1);

	assert_eq!(
		cost_rows(&db),
		vec![paired("a", 20)],
		"the header ran before the curve rows made from its own commit, so the snapshot join paired it with nothing"
	);
}

#[test]
fn rungs_before_header_pair_through_the_view_hop_on_backfill() {
	// Cost must backfill only after curve has, otherwise the header pairs with nothing.
	let db = memory_db();
	create_tables(&db);
	insert_rung(&db, "a", 10);
	insert_header(&db, "a");

	create_curve(&db);
	create_cost(&db, "curve");
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 1);

	assert_eq!(
		cost_rows(&db),
		vec![paired("a", 20)],
		"cost handled the header before the curve rows made from the earlier rung commit"
	);
}

#[test]
fn rungs_before_header_pair_across_fifty_live_rounds() {
	// The live polaris shape; one round where curve commits after the header must already fail the test.
	let db = memory_db();
	create_tables(&db);
	create_curve(&db);
	create_cost(&db, "curve");
	db.await_all_flows_advancing(SETTLE);

	for round in 0..LIVE_ROUNDS {
		let pool = format!("p{round:02}");
		insert_rung(&db, &pool, round as i64);
		insert_header(&db, &pool);
	}
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, LIVE_ROUNDS);

	let want: Vec<_> = (0..LIVE_ROUNDS).map(|round| paired(&format!("p{round:02}"), round as i64 * 2)).collect();
	let got = cost_rows(&db);
	assert_eq!(
		got.len(),
		LIVE_ROUNDS,
		"{} of {LIVE_ROUNDS} headers paired; the rest ran before their curve rows",
		got.len()
	);
	assert_eq!(got, want);
}

#[test]
fn rungs_before_header_pair_through_two_view_hops() {
	// The stamp must survive a view over a view; a second hop that restamps with its input's physical version
	// reorders again.
	let db = memory_db();
	create_tables(&db);
	insert_rung(&db, "a", 10);
	insert_header(&db, "a");

	create_curve(&db);
	create_second_hop(&db);
	create_cost(&db, "curve2");
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 1);
	assert_eq!(db.row_count("FROM app::curve2"), 1, "the second hop is incomplete, so cost proves nothing");

	assert_eq!(
		cost_rows(&db),
		vec![paired("a", 20)],
		"after two hops cost handled the header before the rows made from the earlier rung commit"
	);
}

#[test]
fn a_header_pairs_with_the_rung_value_as_of_its_own_commit() {
	// A snapshot join pairs by source version, so the two rung commits must reach curve as two commits; folded
	// into one the header sees the later px or nothing.
	let db = memory_db();
	create_tables(&db);
	create_curve(&db);
	create_cost(&db, "curve");
	db.await_all_flows_advancing(SETTLE);
	insert_rung(&db, "a", 10);
	insert_header(&db, "a");
	db.command("UPDATE app::level { px: 20 } FILTER { pool == 'a' }");
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 1);

	assert_eq!(
		cost_rows(&db),
		vec![paired("a", 20)],
		"the header must pair with the rung as of its own commit (px 10), not the later update (px 20) nor nothing"
	);
}

#[test]
fn a_backfilled_header_pairs_at_the_snapshot_and_a_live_header_stays_unpaired_with_later_rungs() {
	// At V header and rung are one snapshot and must pair; live, a rung from the header's future must never pair.
	let db = memory_db();
	create_tables(&db);
	insert_header(&db, "a");
	insert_rung(&db, "a", 10);

	create_curve(&db);
	create_cost(&db, "curve");
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 1);
	assert_eq!(
		cost_rows(&db),
		vec![paired("a", 20)],
		"the backfill reads the header and its later rung at one V, so the snapshot join must pair them"
	);

	insert_header(&db, "b");
	db.await_all_flows_advancing(SETTLE);
	insert_rung(&db, "b", 30);
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 2);
	assert_eq!(
		cost_rows(&db),
		vec![paired("a", 20)],
		"a snapshot join must never pair a live header with a rung committed after it"
	);

	insert_header(&db, "c");
	insert_rung(&db, "c", 50);
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 3);
	assert_eq!(
		cost_rows(&db),
		vec![paired("a", 20)],
		"cost ran the curve row from a later rung commit before the header, pairing the header with its future"
	);
}

#[test]
fn a_quiet_upstream_view_does_not_stall_its_consumer() {
	// A gate keyed on upstream output instead of upstream position never opens while curve has nothing to emit.
	let db = memory_db();
	create_tables(&db);
	create_curve(&db);
	create_left_cost(&db);

	insert_header(&db, "a");
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(
		cost_rows(&db),
		vec![("a".to_string(), None)],
		"the unmatched header must still reach cost while curve stays quiet"
	);
}

#[test]
fn a_header_after_a_restart_pairs_with_rungs_made_before_it() {
	// Without this passing, the restart sibling could be failing on reopen or replay rather than on order.
	let (config, _guard) = SqliteConfig::test();
	{
		let mut db = sqlite_db(&config);
		create_tables(&db);
		insert_rung(&db, "a", 10);
		create_curve(&db);
		db.await_all_flows_advancing(SETTLE);
		assert_curve_rows(&db, 1);
		db.stop();
	}

	let db = sqlite_db(&config);
	insert_header(&db, "a");
	create_cost(&db, "curve");
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(cost_rows(&db), vec![paired("a", 20)]);
}

#[test]
fn rungs_before_header_pair_through_the_view_hop_after_a_restart() {
	// The stamp must come back from disk; one held only in memory is gone after the restart and the header runs
	// first again.
	let (config, _guard) = SqliteConfig::test();
	{
		let mut db = sqlite_db(&config);
		create_tables(&db);
		insert_rung(&db, "a", 10);
		insert_header(&db, "a");
		create_curve(&db);
		db.await_all_flows_advancing(SETTLE);
		assert_curve_rows(&db, 1);
		db.stop();
	}

	let db = sqlite_db(&config);
	create_cost(&db, "curve");
	db.await_all_flows_advancing(SETTLE);

	assert_eq!(
		cost_rows(&db),
		vec![paired("a", 20)],
		"replayed from disk, cost handled the header before the curve rows made from the earlier rung commit"
	);
}

#[test]
fn a_view_commit_is_stamped_with_the_table_commit_it_came_from() {
	// A view commit stamped with its own version is what puts every consumer of it out of source order.
	let db = memory_db();
	create_tables(&db);
	create_curve(&db);
	db.await_all_flows_advancing(SETTLE);

	insert_rung(&db, "a", 10);
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 1);

	let level = stamps(&db, level_table(&db));
	assert_eq!(level.len(), 1, "one rung insert must be one level commit");
	assert_eq!(
		level[0].source,
		SourceVersion::from(level[0].commit),
		"a table commit must be stamped with its own version"
	);

	let curve = stamps(&db, view(&db, "curve"));
	assert_eq!(curve.len(), 1, "one rung must produce one curve commit");
	assert!(curve[0].commit > level[0].commit, "the curve commit must land above the rung it came from");
	assert_eq!(
		curve[0].source,
		SourceVersion::from(level[0].commit),
		"the curve commit must carry the rung's version, not its own later one"
	);
}

#[test]
fn a_view_over_a_view_keeps_the_original_table_version() {
	// A second hop that stamps with its input's physical version reorders consumers of the second hop.
	let db = memory_db();
	create_tables(&db);
	create_curve(&db);
	create_second_hop(&db);
	db.await_all_flows_advancing(SETTLE);

	insert_rung(&db, "a", 10);
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 1);
	assert_eq!(db.row_count("FROM app::curve2"), 1, "the second hop is incomplete, so its stamp proves nothing");

	let level = stamps(&db, level_table(&db));
	assert_eq!(level.len(), 1, "one rung insert must be one level commit");
	let curve = stamps(&db, view(&db, "curve"));
	let curve2 = stamps(&db, view(&db, "curve2"));
	assert_eq!(curve2.len(), 1, "one rung must produce one curve2 commit");
	assert!(
		curve2[0].commit > curve[0].commit,
		"curve2 must commit above curve, otherwise this does not test a second hop"
	);
	assert_eq!(
		curve2[0].source,
		SourceVersion::from(level[0].commit),
		"curve2 must carry the rung's version through curve, not curve's commit version"
	);
}

#[test]
fn a_view_with_downstream_readers_keeps_each_source_version() {
	// A reader of curve joins by source version, so a live backlog of two rungs merged into one commit hides one.
	let (config, _guard) = SqliteConfig::test();
	{
		let mut db = sqlite_db(&config);
		create_tables(&db);
		create_curve_and_cost(&db);
		create_depth(&db);
		db.await_all_flows_advancing(SETTLE);
		assert_curve_rows(&db, 0);
		db.stop();
	}
	{
		let mut db = sqlite_db_without_flow(&config);
		insert_rung(&db, "a", 10);
		insert_rung(&db, "b", 30);
		// A stop right after the rungs must not race their release into the commit queue.
		let head = db.engine().current_version().expect("the current version after the rungs");
		db.poll_until(|| (db.engine().commit_released() >= head).then_some(()), SETTLE)
			.expect("the rungs were never released before the stop");
		db.stop();
	}

	let db = sqlite_db(&config);
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 2);
	let level = await_level_commits(&db, 2);

	let depth: Vec<SourceVersion> = stamps(&db, view(&db, "depth")).iter().map(|version| version.source).collect();
	assert_eq!(
		depth,
		vec![SourceVersion::from(level[1].commit)],
		"precondition: the rungs must reach the flows as one backlog, which a view with no readers folds"
	);
	let sources = layer_sources(&db, view(&db, "curve"));
	assert_eq!(
		sources,
		vec![SourceVersion::from(level[0].commit), SourceVersion::from(level[1].commit)],
		"curve must keep each rung's source, one layer per rung, so its join reader pairs each"
	);
}

#[test]
fn a_view_with_no_readers_folds_its_backlog_into_one_commit() {
	// A backfill stamped with a row's own commit, or split per row, breaks the hand-off that goes live after V.
	let db = memory_db();
	create_tables(&db);
	insert_rung(&db, "a", 10);
	insert_rung(&db, "b", 30);
	let level = await_level_commits(&db, 2);
	let head = db.engine().current_version().expect("the current version before the create");

	create_curve(&db);
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, 2);

	let sources: Vec<SourceVersion> =
		stamps(&db, view(&db, "curve")).iter().map(|version| version.source).collect();
	let v = *sources.first().expect("the backfill commit never reached the commit stream");
	assert_eq!(sources, vec![v], "both rungs must land in one backfill commit stamped with its snapshot version V");
	assert!(
		v >= SourceVersion::from(level[1].commit),
		"the snapshot at V {v:?} must cover the newest rung {:?}",
		level[1].commit
	);
	assert!(
		v > SourceVersion::from(head),
		"V {v:?} must be read after the create, above {head:?}, not taken from the newest rung's own commit"
	);
}

#[test]
fn two_tables_in_one_commit_pair_through_a_snapshot_join() {
	// A snapshot join must apply a version's right side before its left, or a same-commit left row pairs with
	// nothing.
	let db = memory_db();
	create_tables(&db);
	db.admin("CREATE DEFERRED VIEW app::cost { pool: utf8, usd: int64 } AS { \
		 FROM app::snap \
		 INNER JOIN { FROM app::level } AS l USING (pool, l.pool) WITH { emit: false, latest: true } \
		 MAP { pool, usd: l_px } }");

	db.command("INSERT app::level [{ pool: 'a', px: 10 }]; INSERT app::snap [{ pool: 'a' }]");
	db.await_all_flows_advancing(SETTLE);
	assert_eq!(cost_rows(&db), vec![paired("a", 10)]);
}

#[test]
fn a_view_on_the_left_and_a_table_on_the_right_in_one_commit_pair_through_an_emit_off_join() {
	// A view-fed left that runs before its same-commit right pairs with nothing, and emit off never repairs it.
	let db = memory_db();
	create_tables(&db);
	create_head(&db);
	db.admin("CREATE DEFERRED VIEW app::cost { pool: utf8, usd: int64 } AS { \
		 FROM app::head \
		 INNER JOIN { FROM app::level } AS l USING (pool, l.pool) WITH { emit: false, latest: true } \
		 MAP { pool, usd: l_px } }");

	db.command("INSERT app::level [{ pool: 'a', px: 10 }]; INSERT app::snap [{ pool: 'a' }]");
	db.await_all_flows_advancing(SETTLE);
	assert_eq!(cost_rows(&db), vec![paired("a", 10)]);
}

#[test]
fn two_views_made_from_one_commit_pair_across_fifty_live_rounds() {
	// A join over two views of one table must see both sides of a source together, whichever producer commits
	// first.
	let db = memory_db();
	create_tables(&db);
	create_curve(&db);
	create_depth(&db);
	create_diamond_cost(&db);
	db.await_all_flows_advancing(SETTLE);

	for round in 0..LIVE_ROUNDS {
		insert_rung(&db, &format!("p{round:02}"), round as i64);
	}
	db.await_all_flows_advancing(SETTLE);
	assert_curve_rows(&db, LIVE_ROUNDS);
	assert_eq!(
		db.row_count("FROM app::depth"),
		LIVE_ROUNDS,
		"the depth view itself is incomplete, so a wrong cost says nothing about ordering across the hops"
	);

	let want: Vec<_> = (0..LIVE_ROUNDS).map(|round| paired(&format!("p{round:02}"), round as i64 * 2)).collect();
	let got = cost_rows(&db);
	assert_eq!(
		got.len(),
		LIVE_ROUNDS,
		"{} of {LIVE_ROUNDS} depth rows paired; the rest ran before the curve row made from the same commit",
		got.len()
	);
	assert_eq!(got, want);
}
