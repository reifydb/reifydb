// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	ops::Range,
	path::Path,
	sync::{Arc, Mutex},
	thread,
	time::Duration as StdDuration,
};

use reifydb::{
	ConfigKey, DurableConsumeOptions, DurableConsumer, DurableMark, EphemeralSubscriptionRows, Params, ResultSet,
	SqliteConfig, Value,
	value::value::{
		change_op::ChangeOp, duration::Duration, ephemeral_subscription::hydrate_rows::HydrateRows,
		identity::IdentityId,
	},
};
use reifydb_testing::{assert::rows, db::TestDb, prelude::*, tempdir::temp_dir};
use reifydb_value::params;

const TIMEOUT: Duration = Duration::from_seconds_const(30);

const ROWS_ALL: EphemeralSubscriptionRows = EphemeralSubscriptionRows {
	hydrate: Some(HydrateRows::new(100_000)),
	rows_max: None,
};

const SOURCE: &str = "CREATE TABLE m::l { id: int32, k: Option(int32), v: int32 }";

const HIGH: &str =
	"CREATE TRANSACTIONAL VIEW m::f { id: int32, k: Option(int32), v: int32 } AS { FROM m::l | filter { v > 40 } }";

const FLOATS: &[&str] = &["-1e10", "-2.5", "-0.001", "0.0", "0.001", "1.5", "3.0", "1e20", "-1e-20"];

const TEXTS: &[&str] = &["''", "'a'", "'ab'", "'b'", "'B'", "'aa'", "'a b'", "'z'", "'10'", "'9'"];

const WHOLES: &[&str] = &[
	"none",
	"-9223372036854775808",
	"-65536",
	"-256",
	"-1",
	"0",
	"1",
	"255",
	"256",
	"65536",
	"9223372036854775807",
];

const QUERY: &str = "FROM m::l | filter { v > 40 } | map { id, v }";

struct Rng(u64);

impl Rng {
	fn next(&mut self) -> u64 {
		self.0 = self.0.wrapping_add(0x9E37_79B9_7F4A_7C15);
		let mut z = self.0;
		z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
		z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
		z ^ (z >> 31)
	}

	fn below(&mut self, bound: u64) -> u64 {
		self.next() % bound
	}

	fn chance(&mut self, pct: u64) -> bool {
		self.below(100) < pct
	}
}

struct Shape {
	tables: &'static [&'static str],
	views: &'static [&'static str],
	checks: &'static [(&'static str, &'static str)],
}

fn key(rng: &mut Rng) -> String {
	match rng.chance(20) {
		true => "none".to_string(),
		false => (rng.below(5) + 1).to_string(),
	}
}

fn batches_of(seed: u64, shape: &Shape, steps: usize) -> Vec<Vec<String>> {
	let mut rng = Rng(seed);
	let mut live: Vec<(&'static str, u64)> = Vec::new();
	let mut next_id = 1u64;
	let mut batches = Vec::new();
	for _ in 0..steps {
		let mut statements = Vec::new();
		for _ in 0..(1 + rng.below(6)) {
			let pick = rng.below(100);
			if pick < 40 || live.is_empty() {
				let table = shape.tables[rng.below(shape.tables.len() as u64) as usize];
				let mut tuples = Vec::new();
				for _ in 0..(1 + rng.below(3)) {
					tuples.push(format!(
						"{{ id: {next_id}, k: {}, v: {} }}",
						key(&mut rng),
						rng.below(100)
					));
					live.push((table, next_id));
					next_id += 1;
				}
				statements.push(format!("INSERT m::{table} [{}]", tuples.join(", ")));
				continue;
			}
			let at = rng.below(live.len() as u64) as usize;
			let (table, id) = live[at];
			if pick < 60 {
				statements.push(format!(
					"UPDATE m::{table} {{ v: {} }} FILTER {{ id == {id} }}",
					rng.below(100)
				));
			} else if pick < 70 {
				statements.push(format!(
					"UPDATE m::{table} {{ k: {} }} FILTER {{ id == {id} }}",
					key(&mut rng)
				));
			} else if pick < 78 {
				let k = rng.below(5) + 1;
				statements.push(format!("UPDATE m::{table} {{ v: v + 7 }} FILTER {{ k == {k} }}"));
			} else if pick < 84 {
				let k = rng.below(5) + 1;
				statements.push(format!("DELETE m::{table} FILTER {{ k == {k} and v < 50 }}"));
			} else if pick < 94 {
				live.remove(at);
				statements.push(format!("DELETE m::{table} FILTER {{ id == {id} }}"));
			} else {
				statements.push(format!("DELETE m::{table} FILTER {{ id == {id} }}"));
				statements.push(format!(
					"INSERT m::{table} [{{ id: {id}, k: {}, v: {} }}]",
					key(&mut rng),
					rng.below(100)
				));
			}
		}
		batches.push(statements);
	}
	batches
}

fn render(row: &[(String, Value)]) -> String {
	row.iter().map(|(name, value)| format!("{name}={value}")).collect::<Vec<_>>().join(" ")
}

fn sorted_result_sets(result_sets: &[ResultSet]) -> Vec<String> {
	let mut out: Vec<String> = rows(result_sets).into_iter().map(|row| render(&row)).collect();
	out.sort();
	out
}

fn sorted(db: &TestDb, rql: &str) -> Vec<String> {
	let mut out: Vec<String> = rql.split(" ;; ").flat_map(|part| sorted_result_sets(&db.query(part))).collect();
	out.sort();
	out
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Pace {
	Early,
	Late,
	Reopened,
}

fn opened(pace: Pace, path: &Path) -> TestDb {
	let builder = TestDb::builder().running_clock().with_flow(|f| f);
	match pace {
		Pace::Reopened => builder.sqlite(SqliteConfig::new(path)),
		Pace::Early | Pace::Late => builder.memory(),
	}
}

fn outside(db: &TestDb, shape: &Shape, when: &str) -> Option<String> {
	for (view, oracle) in shape.checks {
		let (got, want) = (sorted(db, view), sorted(db, oracle));
		if got != want {
			return Some(format!("{when}: `{view}`\n  view:     {got:#?}\n  expected: {want:#?}"));
		}
	}
	None
}

fn divergence(shape: &Shape, pace: Pace, seed: u64, batches: &[Vec<String>]) -> Option<String> {
	let mut report = None;
	temp_dir(|dir| {
		let path = dir.join("txviews.reifydb");
		let mut db = opened(pace, &path);
		let mut rng = Rng(seed ^ 0xABCD);
		db.admin("CREATE NAMESPACE m");
		for table in shape.tables {
			db.admin(&format!("CREATE TABLE m::{table} {{ id: int32, k: Option(int32), v: int32 }}"));
		}
		let create_at = match pace {
			Pace::Late => batches.len() / 3,
			Pace::Early | Pace::Reopened => 0,
		};
		'run: for (step, batch) in batches.iter().enumerate() {
			if step == create_at {
				for view in shape.views {
					db.admin(view);
				}
				if let Some(found) = outside(&db, shape, &format!("{pace:?}, right after the creates")) {
					report = Some(found);
					break 'run;
				}
			}
			let mode = rng.below(4);
			if mode == 0 || step < create_at {
				db.command(&batch.join("; "));
			} else {
				let rolled_back = mode == 3;
				let mut txn = db.engine().begin_command(IdentityId::root()).expect("begin");
				for statement in batch {
					let ran = txn.rql(statement, Params::None);
					assert!(ran.error.is_none(), "{statement} failed: {:?}", ran.error);
					for (view, oracle) in shape.checks {
						let got = txn.rql(view, Params::None);
						assert!(got.error.is_none(), "{view} failed: {:?}", got.error);
						let got = sorted_result_sets(&got.result_sets);
						let mut want = Vec::new();
						for part in oracle.split(" ;; ") {
							let ran = txn.rql(part, Params::None);
							assert!(ran.error.is_none(), "{part} failed: {:?}", ran.error);
							want.extend(sorted_result_sets(&ran.result_sets));
						}
						want.sort();
						if got != want {
							report = Some(format!(
								"{pace:?}, inside the transaction of batch {step} {batch:?} after `{statement}`: `{view}`\n  view:     {got:#?}\n  expected: {want:#?}"
							));
							break 'run;
						}
					}
				}
				if rolled_back {
					txn.rollback().expect("rollback");
					if let Some(found) =
						outside(&db, shape, &format!("{pace:?}, after the rollback of batch {step} {batch:?}"))
					{
						report = Some(found);
						break 'run;
					}
					db.command(&batch.join("; "));
				} else {
					txn.commit().expect("commit");
				}
			}
			if pace == Pace::Reopened && step % 5 == 4 {
				db.stop();
				drop(db);
				db = opened(pace, &path);
			}
			if step < create_at {
				continue;
			}
			if let Some(found) = outside(&db, shape, &format!("{pace:?}, after batch {step} {batch:?}")) {
				report = Some(found);
				break 'run;
			}
		}
		db.stop();
		Ok(())
	})
	.expect("the scratch directory is created and removed");
	report
}

fn assert_views_match(shape: &Shape, seeds: Range<u64>, steps: usize) {
	for seed in seeds {
		let batches = batches_of(seed, shape, steps);
		let paces: &[Pace] = match seed % 4 {
			0 => &[Pace::Early, Pace::Late, Pace::Reopened],
			1 => &[Pace::Early, Pace::Late],
			_ => &[Pace::Early],
		};
		for pace in paces {
			if let Some(report) = divergence(shape, *pace, seed, &batches) {
				let mut small = batches.clone();
				let mut at = 0;
				while at < small.len() {
					let mut shorter = small.clone();
					shorter.remove(at);
					match divergence(shape, *pace, seed, &shorter) {
						Some(_) => small = shorter,
						None => at += 1,
					}
				}
				let report = divergence(shape, *pace, seed, &small).unwrap_or(report);
				panic!("seed {seed}: the view left its defining query\nbatches:\n{small:#?}\n{report}");
			}
		}
	}
}

#[test]
fn a_transactional_filter_view_equals_its_query_inside_and_after_every_transaction() {
	// Without exact maintenance a row that leaves the filter stays in the view, or a rolled back write shows.
	assert_views_match(
		&Shape {
			tables: &["l"],
			views: &[
				"CREATE TRANSACTIONAL VIEW m::f { id: int32, k: Option(int32), v: int32 } AS { FROM m::l | filter { v > 40 } }",
				"CREATE TRANSACTIONAL VIEW m::g { id: int32, k: Option(int32), v: int32 } AS { FROM m::l | filter { k > 2 or v < 20 } }",
			],
			checks: &[
				("FROM m::f", "FROM m::l | filter { v > 40 }"),
				("FROM m::g", "FROM m::l | filter { k > 2 or v < 20 }"),
			],
		},
		0..12,
		30,
	);
}

#[test]
fn a_transactional_map_and_extend_view_equals_its_query_inside_and_after_every_transaction() {
	// Without recomputing the mapped cells on update the view keeps the value of the old source row.
	assert_views_match(
		&Shape {
			tables: &["l"],
			views: &[
				"CREATE TRANSACTIONAL VIEW m::p { id: int32, w: int32 } AS { FROM m::l | map { id, w: cast(v * 2 + 1, int32) } }",
				"CREATE TRANSACTIONAL VIEW m::e { id: int32, k: Option(int32), v: int32, big: bool } AS { FROM m::l | filter { v > 10 } | extend { big: v > 50 } }",
			],
			checks: &[
				("FROM m::p", "FROM m::l | map { id, w: cast(v * 2 + 1, int32) }"),
				("FROM m::e", "FROM m::l | filter { v > 10 } | extend { big: v > 50 }"),
			],
		},
		0..12,
		30,
	);
}

#[test]
fn a_transactional_union_view_equals_its_query_inside_and_after_every_transaction() {
	// Without a row identity per branch two source rows of one row number overwrite each other in the view.
	assert_views_match(
		&Shape {
			tables: &["l", "r"],
			views: &[
				"CREATE TRANSACTIONAL VIEW m::u { id: int32, k: Option(int32), v: int32 } AS { FROM m::l | union { FROM m::r } }",
				"CREATE TRANSACTIONAL VIEW m::s { id: int32, k: Option(int32), v: int32 } AS { FROM m::l | filter { v > 30 } | union { FROM m::l | filter { v < 60 } } }",
			],
			checks: &[
				("FROM m::u", "FROM m::l ;; FROM m::r"),
				("FROM m::s", "FROM m::l | filter { v > 30 } ;; FROM m::l | filter { v < 60 }"),
			],
		},
		0..12,
		30,
	);
}

#[test]
fn a_transactional_view_chain_equals_its_query_inside_and_after_every_transaction() {
	// Without running the flows in dependency order the second view reads the first one before it is updated.
	assert_views_match(
		&Shape {
			tables: &["l", "r"],
			views: &[
				"CREATE TRANSACTIONAL VIEW m::a { id: int32, k: Option(int32), v: int32 } AS { FROM m::l | filter { v > 20 } }",
				"CREATE TRANSACTIONAL VIEW m::b { id: int32, v: int32 } AS { FROM m::a | filter { v < 80 } | map { id, v } }",
				"CREATE TRANSACTIONAL VIEW m::c { id: int32, v: int32 } AS { FROM m::b | union { FROM m::r | map { id, v } } }",
				"CREATE TRANSACTIONAL VIEW m::d { id: int32, v: int32 } AS { FROM m::c | sort { v } }",
			],
			checks: &[
				("FROM m::a", "FROM m::l | filter { v > 20 }"),
				("FROM m::b", "FROM m::l | filter { v > 20 } | filter { v < 80 } | map { id, v }"),
				(
					"FROM m::c",
					"FROM m::l | filter { v > 20 } | filter { v < 80 } | map { id, v } ;; FROM m::r | map { id, v }",
				),
				(
					"FROM m::d",
					"FROM m::l | filter { v > 20 } | filter { v < 80 } | map { id, v } ;; FROM m::r | map { id, v }",
				),
			],
		},
		0..12,
		30,
	);
}

#[derive(Default)]
struct Subscriber {
	held: BTreeMap<String, String>,
	faults: Vec<String>,
	result_sets: usize,
}

impl Subscriber {
	fn apply(&mut self, result_sets: &[ResultSet]) {
		for result_set in result_sets {
			self.result_sets += 1;
			let op = result_set.op.expect("a subscription result set carries its op");
			for row in result_set.to_rows() {
				let number = row
					.iter()
					.find(|(name, _)| name == "#rownum")
					.map(|(_, value)| value.to_string())
					.expect("a subscription row carries its row number");
				let body: Vec<(String, Value)> =
					row.into_iter().filter(|(name, _)| !name.starts_with('#')).collect();
				let body = render(&body);
				let known = self.held.get(&number).cloned();
				match (op, known) {
					(ChangeOp::Insert | ChangeOp::Enter, None) => {
						self.held.insert(number, body);
					}
					(ChangeOp::Insert | ChangeOp::Enter, Some(old)) => {
						self.faults.push(format!(
							"insert of row {number} `{body}` that is already held as `{old}`"
						));
						self.held.insert(number, body);
					}
					(ChangeOp::Update, Some(_)) => {
						self.held.insert(number, body);
					}
					(ChangeOp::Update, None) => {
						self.faults.push(format!(
							"update of row {number} `{body}` that was never inserted"
						));
						self.held.insert(number, body);
					}
					(ChangeOp::Remove | ChangeOp::Leave, Some(old)) => {
						if old != body {
							self.faults.push(format!(
								"remove of row {number} carries `{body}`, held is `{old}`"
							));
						}
						self.held.remove(&number);
					}
					(ChangeOp::Remove | ChangeOp::Leave, None) => {
						self.faults.push(format!(
							"remove of row {number} `{body}` that is not held"
						));
					}
				}
			}
		}
	}

	fn rows(&self) -> Vec<String> {
		let mut out: Vec<String> = self.held.values().cloned().collect();
		out.sort();
		out
	}
}

struct Feed {
	ddl: &'static [&'static str],
	subscription: &'static str,
	oracle: &'static str,
	deferred: bool,
	take: Option<usize>,
}

#[derive(Clone, Copy, Debug, PartialEq)]
enum Reader {
	EveryBatch,
	EveryFourth,
	Late,
	WhileWriting,
}

fn settle(db: &TestDb, feed: &Feed) {
	if feed.deferred {
		db.await_all_flows_advancing(TIMEOUT);
	}
	db.caught_up().expect("the subscription pipeline catches up");
}

fn feed_divergence(feed: &Feed, reader: Reader, seed: u64, batches: &[Vec<String>]) -> Option<String> {
	let db = TestDb::builder().running_clock().with_flow(|f| f).memory();
	let mut rng = Rng(seed ^ 0x5EED);
	db.admin("CREATE NAMESPACE m");
	db.admin("CREATE TABLE m::l { id: int32, k: Option(int32), v: int32 }");
	for statement in feed.ddl {
		db.admin(statement);
	}
	let subscribe =
		|| db.ephemeral_subscribe_as_root(feed.subscription, Params::None, ROWS_ALL).expect("subscribe");
	let mut subscriber = Subscriber::default();
	let subscribe_at = match reader {
		Reader::EveryBatch | Reader::EveryFourth => 0,
		Reader::Late | Reader::WhileWriting => batches.len() / 3,
	};
	let mut subscription = None;
	let check = |subscriber: &Subscriber, when: String| -> Option<String> {
		let want = sorted(&db, feed.oracle);
		let got = subscriber.rows();
		let same = match feed.take {
			Some(limit) => got.len() == limit.min(want.len()) && got.iter().all(|row| want.contains(row)),
			None => got == want,
		};
		match (subscriber.faults.is_empty(), same) {
			(true, true) => None,
			_ => Some(format!(
				"{reader:?}, {when}\n  faults:     {:#?}\n  subscriber: {got:#?}\n  expected:   {want:#?}",
				subscriber.faults
			)),
		}
	};
	if reader == Reader::WhileWriting {
		for batch in &batches[..subscribe_at] {
			db.command(&batch.join("; "));
		}
		let found = thread::scope(|scope| {
			let writer = scope.spawn(|| {
				for batch in &batches[subscribe_at..] {
					db.command(&batch.join("; "));
				}
			});
			thread::sleep(StdDuration::from_millis(rng.below(30)));
			let subscription = subscribe();
			writer.join().expect("the writer finishes");
			settle(&db, feed);
			subscriber.apply(&subscription.drain(usize::MAX));
			check(&subscriber, "after a subscribe that raced the writer".to_string())
		});
		return found;
	}
	for (step, batch) in batches.iter().enumerate() {
		if step == subscribe_at {
			if feed.deferred {
				db.await_all_flows_advancing(TIMEOUT);
			}
			subscription = Some(subscribe());
		}
		if rng.chance(20) {
			let mut txn = db.engine().begin_command(IdentityId::root()).expect("begin");
			for statement in batch {
				let ran = txn.rql(statement, Params::None);
				assert!(ran.error.is_none(), "{statement} failed: {:?}", ran.error);
			}
			txn.rollback().expect("rollback");
		}
		db.command(&batch.join("; "));
		let Some(subscription) = subscription.as_ref() else {
			continue;
		};
		if reader == Reader::EveryFourth && step % 4 != 3 && step + 1 != batches.len() {
			continue;
		}
		settle(&db, feed);
		subscriber.apply(&subscription.drain(usize::MAX));
		if let Some(found) = check(&subscriber, format!("after batch {step} {batch:?}")) {
			return Some(found);
		}
	}
	assert!(subscriber.result_sets > 0, "the subscriber must have seen result sets, or the run proves nothing");
	None
}

fn assert_subscriber_follows(feed: &Feed, seeds: Range<u64>, steps: usize) {
	let shape = Shape {
		tables: &["l"],
		views: &[],
		checks: &[],
	};
	for seed in seeds {
		let batches = batches_of(seed, &shape, steps);
		for reader in [Reader::EveryBatch, Reader::EveryFourth, Reader::Late, Reader::WhileWriting] {
			if let Some(report) = feed_divergence(feed, reader, seed, &batches) {
				panic!("seed {seed}: the subscriber left the query\n{report}");
			}
		}
	}
}

#[test]
fn a_subscriber_of_a_filtered_and_mapped_table_holds_the_query_result_after_every_drain() {
	// Without exactly-once delivery in commit order the replayed diffs leave a stale, missing or doubled row.
	assert_subscriber_follows(
		&Feed {
			ddl: &[],
			subscription: "FROM m::l | filter { v > 40 } | map { id, v }",
			oracle: "FROM m::l | filter { v > 40 } | map { id, v }",
			deferred: false,
			take: None,
		},
		0..8,
		30,
	);
}

#[test]
fn a_subscriber_of_a_whole_table_holds_the_table_after_every_drain() {
	// Without a hand-off at one version a row written during the subscribe arrives twice or never.
	assert_subscriber_follows(
		&Feed {
			ddl: &[],
			subscription: "FROM m::l",
			oracle: "FROM m::l",
			deferred: false,
			take: None,
		},
		0..8,
		30,
	);
}

#[test]
fn a_subscriber_of_a_transactional_view_holds_the_view_after_every_drain() {
	// Without the view rows in the commit entry a subscriber of the view sees nothing of a source write.
	assert_subscriber_follows(
		&Feed {
			ddl: &[
				"CREATE TRANSACTIONAL VIEW m::f { id: int32, k: Option(int32), v: int32 } AS { FROM m::l | filter { k > 2 or v < 20 } }",
			],
			subscription: "FROM m::f | map { id, v }",
			oracle: "FROM m::l | filter { k > 2 or v < 20 } | map { id, v }",
			deferred: false,
			take: None,
		},
		0..8,
		30,
	);
}

#[test]
fn a_subscriber_of_a_deferred_view_holds_the_view_after_every_drain() {
	// Without following the view's own commits a subscriber of a deferred view lags a write for good.
	assert_subscriber_follows(
		&Feed {
			ddl: &[
				"CREATE DEFERRED VIEW m::dv { id: int32, k: Option(int32), v: int32 } AS { FROM m::l | filter { v > 30 } }",
			],
			subscription: "FROM m::dv | filter { v < 90 }",
			oracle: "FROM m::l | filter { v > 30 } | filter { v < 90 }",
			deferred: true,
			take: None,
		},
		0..8,
		30,
	);
}

#[test]
fn a_subscriber_of_a_distinct_holds_the_distinct_after_every_drain() {
	// Without a count per value the first remove of a duplicated value withdraws it while a twin row still holds
	// it.
	assert_subscriber_follows(
		&Feed {
			ddl: &[],
			subscription: "FROM m::l | map { k } | distinct { k }",
			oracle: "FROM m::l | map { k } | distinct { k }",
			deferred: false,
			take: None,
		},
		0..8,
		30,
	);
}

#[test]
fn a_subscriber_of_a_take_holds_that_many_live_rows_after_every_drain() {
	// Without a refill on delete the subscriber holds fewer rows than the limit while the table has more.
	assert_subscriber_follows(
		&Feed {
			ddl: &[],
			subscription: "FROM m::l | take 4",
			oracle: "FROM m::l",
			deferred: false,
			take: Some(4),
		},
		0..8,
		30,
	);
}

#[test]
fn subscribers_that_join_while_a_writer_commits_each_hold_the_query_result() {
	// Without a hand-off at one version a commit that lands during the subscribe is delivered twice or never.
	let shape = Shape {
		tables: &["l"],
		views: &[],
		checks: &[],
	};
	for seed in 0..4 {
		let db = TestDb::builder().running_clock().with_flow(|f| f).memory();
		db.admin("CREATE NAMESPACE m");
		db.admin("CREATE TABLE m::l { id: int32, k: Option(int32), v: int32 }");
		db.admin(
			"CREATE TRANSACTIONAL VIEW m::f { id: int32, k: Option(int32), v: int32 } AS { FROM m::l | filter { v > 20 } }",
		);
		let batches = batches_of(seed, &shape, 400);
		let queries =
			["FROM m::l | filter { v > 40 } | map { id, v }", "FROM m::f | map { id, v }", "FROM m::l"];
		let subscriptions = thread::scope(|scope| {
			let writer = scope.spawn(|| {
				for batch in &batches {
					db.command(&batch.join("; "));
				}
			});
			let mut joined = Vec::new();
			for round in 0..12 {
				thread::sleep(StdDuration::from_millis(15));
				let query = queries[round % queries.len()];
				let subscription = db
					.ephemeral_subscribe_as_root(query, Params::None, ROWS_ALL)
					.expect("subscribe");
				joined.push((query, !writer.is_finished(), subscription));
			}
			writer.join().expect("the writer finishes");
			joined
		});
		db.caught_up().expect("the subscription pipeline catches up");
		assert!(subscriptions.iter().any(|(_, racing, _)| *racing), "no subscribe raced the writer");
		for (at, (query, _, subscription)) in subscriptions.iter().enumerate() {
			let mut subscriber = Subscriber::default();
			subscriber.apply(&subscription.drain(usize::MAX));
			assert_eq!(
				subscriber.faults,
				Vec::<String>::new(),
				"seed {seed}, subscriber {at} of `{query}`"
			);
			assert_eq!(subscriber.rows(), sorted(&db, query), "seed {seed}, subscriber {at} of `{query}`");
		}
	}
}

fn view_db() -> TestDb {
	let db = TestDb::builder().running_clock().with_flow(|f| f).memory();
	db.admin("CREATE NAMESPACE m");
	db.admin(SOURCE);
	db
}

#[test]
fn a_bulk_insert_reaches_a_transactional_view_like_an_rql_insert() {
	// Without the view run in the bulk path a bulk loaded row is in the table and not in the view.
	let db = view_db();
	db.admin(HIGH);
	let mut builder = db.engine().bulk_insert(IdentityId::root());
	builder.table("m::l")
		.row(params! { id: 1, k: 1, v: 50 })
		.row(params! { id: 2, k: Value::none(), v: 10 })
		.row(params! { id: 3, k: 2, v: 90 })
		.done();
	builder.execute().expect("bulk insert");
	assert_eq!(sorted(&db, "FROM m::f"), sorted(&db, "FROM m::l | filter { v > 40 }"));
	assert_eq!(sorted(&db, "FROM m::f").len(), 2);
}

#[test]
fn a_subscriber_that_never_drains_is_told_it_overran_and_gets_no_partial_stream() {
	// Without the overrun mark a slow subscriber reads a stream with a silent hole in it.
	let db = view_db();
	let subscription = db.ephemeral_subscribe_as_root("FROM m::l", Params::None, ROWS_ALL).expect("subscribe");
	for id in 0..1200 {
		db.command(&format!("INSERT m::l [{{ id: {id}, k: 1, v: 1 }}]"));
	}
	let refused = db.caught_up().is_err();
	let overrun = subscription.overrun();
	let mut subscriber = Subscriber::default();
	subscriber.apply(&subscription.drain(usize::MAX));
	match overrun {
		Some(_) => assert!(
			refused && subscriber.held.is_empty(),
			"refused {refused}, held {}",
			subscriber.held.len()
		),
		None => assert_eq!(subscriber.rows(), sorted(&db, "FROM m::l")),
	}
	assert!(overrun.is_some(), "1200 commits against a buffer of 1024 batches must overrun");
}

fn keys_in_order(db: &TestDb, rql: &str, columns: &[&str]) -> Vec<String> {
	rows(&db.query(rql))
		.into_iter()
		.map(|row| {
			let kept: Vec<(String, Value)> =
				row.into_iter().filter(|(name, _)| columns.contains(&name.as_str())).collect();
			render(&kept)
		})
		.collect()
}

#[test]
fn a_sorted_transactional_view_lists_its_rows_in_the_order_of_its_query() {
	// Without an order preserving key encoding a negative, a none or a longer text lands at the wrong place.
	let sorts: &[(&str, &str, &[&str])] = &[
		("of", "sort { f }", &["f"]),
		("ofa", "sort { f: asc }", &["f"]),
		("os", "sort { s }", &["s"]),
		("osa", "sort { s: asc }", &["s"]),
		("on", "sort { n }", &["n"]),
		("ona", "sort { n: asc }", &["n"]),
		("osn", "sort { s: asc, n: desc }", &["s", "n"]),
		("onf", "sort { n: asc, f: asc }", &["n", "f"]),
	];
	for seed in 0..6u64 {
		let db = TestDb::builder().running_clock().with_flow(|f| f).memory();
		let mut rng = Rng(seed);
		db.admin("CREATE NAMESPACE m");
		db.admin("CREATE TABLE m::o { id: int32, f: float64, s: utf8, n: Option(int64) }");
		for (name, body, _) in sorts {
			db.admin(&format!(
				"CREATE TRANSACTIONAL VIEW m::{name} {{ id: int32, f: float64, s: utf8, n: Option(int64) }} AS {{ FROM m::o | {body} }}"
			));
		}
		let pick = |rng: &mut Rng, from: &[&'static str]| from[rng.below(from.len() as u64) as usize];
		for step in 0..40u64 {
			let id = rng.below(25);
			let rql = match rng.below(4) {
				0 => format!("DELETE m::o FILTER {{ id == {id} }}"),
				1 => format!(
					"UPDATE m::o {{ f: {}, s: {}, n: {} }} FILTER {{ id == {id} }}",
					pick(&mut rng, FLOATS),
					pick(&mut rng, TEXTS),
					pick(&mut rng, WHOLES)
				),
				_ => format!(
					"INSERT m::o [{{ id: {}, f: {}, s: {}, n: {} }}]",
					100 + step,
					pick(&mut rng, FLOATS),
					pick(&mut rng, TEXTS),
					pick(&mut rng, WHOLES)
				),
			};
			db.command(&rql);
			for (name, body, columns) in sorts {
				assert_eq!(
					keys_in_order(&db, &format!("FROM m::{name}"), columns),
					keys_in_order(&db, &format!("FROM m::o | {body}"), columns),
					"seed {seed}, `{body}` after step {step} `{rql}`"
				);
				assert_eq!(
					sorted(&db, &format!("FROM m::{name}")),
					sorted(&db, "FROM m::o"),
					"seed {seed}, `{body}`"
				);
			}
		}
	}
}

type Records = Arc<Mutex<Vec<Vec<(String, Value)>>>>;

fn consume(db: &TestDb, log: &Records) -> DurableConsumer {
	let log = log.clone();
	let options = DurableConsumeOptions {
		lease_ttl: Some(Duration::from_seconds_const(1)),
		..DurableConsumeOptions::default()
	};
	db.durable_consume_as_root("m::feed", "w1", options, move |record| {
		log.lock().unwrap().push(record.values.clone());
		DurableMark::Accept
	})
	.expect("consume")
}

fn replayed(records: &[Vec<(String, Value)>]) -> (Vec<String>, Vec<String>) {
	let mut held: BTreeMap<String, String> = BTreeMap::new();
	let mut faults = Vec::new();
	let mut applied: BTreeSet<u64> = BTreeSet::new();
	for record in records {
		let field = |name: &str| {
			record.iter()
				.find(|(column, _)| column == name)
				.map(|(_, value)| value.clone())
				.unwrap_or_else(|| panic!("a record carries `{name}`"))
		};
		let (Value::Uint64(item), Value::Uint32(attempt)) = (field("item"), field("attempt")) else {
			panic!("a record carries its item and attempt typed, got {record:?}");
		};
		if applied.contains(&item) {
			if attempt < 2 {
				faults.push(format!("item {item} was delivered twice as a first attempt"));
			}
			continue;
		}
		applied.insert(item);
		let number = field("source_rownum").to_string();
		let body = format!("id={} v={}", field("id"), field("v"));
		let known = held.get(&number).cloned();
		match (field("change").to_string().as_str(), known) {
			("insert", None) | ("update", Some(_)) => {
				held.insert(number, body);
			}
			("remove", Some(_)) => {
				held.remove(&number);
			}
			(change, known) => {
				faults.push(format!(
					"{change} of row {number} `{body}` while the consumer holds {known:?}"
				));
			}
		}
	}
	let mut rows: Vec<String> = held.into_values().collect();
	rows.sort();
	(rows, faults)
}

mod slow_tests {
	use super::*;

	#[test]
	fn a_durable_consumer_holds_the_query_result_across_a_restart_with_no_gap_and_no_double() {
		// Without a saved position per item a restart loses the changes in flight or delivers an accepted one
		// again.
		let shape = Shape {
			tables: &["l"],
			views: &[],
			checks: &[],
		};
		for seed in 0..8u64 {
			let batches = batches_of(seed, &shape, 40);
			temp_dir(|dir| {
				let path = dir.join("durable.reifydb");
				let open = || {
					TestDb::builder()
						.running_clock()
						.lifecycle_auto()
						.with_config(
							ConfigKey::QueueLeaseTimeoutInterval,
							Value::Duration(Duration::from_milliseconds_const(50)),
						)
						.with_flow(|f| f)
						.sqlite(SqliteConfig::new(&path))
				};
				let log = Records::default();
				let mut db = open();
				db.admin("CREATE NAMESPACE m");
				db.admin(SOURCE);
				db.command(&batches[0].join("; "));
				db.admin(
					"create durable subscription m::feed { id: int32, v: int32 } as { from m::l filter { v > 40 } map { id, v } }",
				);
				let consumer = consume(&db, &log);
				for batch in &batches[1..20] {
					db.command(&batch.join("; "));
				}
				if seed % 2 == 0 {
					db.await_all_flows_advancing(TIMEOUT);
				}
				consumer.durable_cancel();
				db.stop();
				drop(db);
				db = open();
				for batch in &batches[20..30] {
					db.command(&batch.join("; "));
				}
				let _consumer = consume(&db, &log);
				for batch in &batches[30..] {
					db.command(&batch.join("; "));
				}
				db.await_all_flows_advancing(TIMEOUT);
				let want = sorted(&db, QUERY);
				let settled = db.poll_until(
					|| {
						let (rows, _) = replayed(&log.lock().unwrap());
						(rows == want).then_some(())
					},
					TIMEOUT,
				);
				let (rows, faults) = replayed(&log.lock().unwrap());
				assert_eq!(faults, Vec::<String>::new(), "seed {seed}");
				assert_eq!(rows, want, "seed {seed}, settled: {}", settled.is_some());
				db.stop();
				Ok(())
			})
			.expect("the scratch directory is created and removed");
		}
	}
}
