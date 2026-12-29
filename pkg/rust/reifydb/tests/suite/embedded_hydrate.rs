// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb::{
	Database, EphemeralSubscription, EphemeralSubscriptionRows, HydrateRows, RowsMax, WithSubsystem, embedded,
};
use reifydb_value::{
	params::Params,
	value::{Value, change_op::ChangeOp},
};

fn database() -> Database {
	let db = embedded::memory().with_flow(|flow| flow).build().unwrap();
	db.admin_as_root("CREATE NAMESPACE app", Params::None).unwrap();
	db.admin_as_root("CREATE TABLE app::t { id: int32, n: int32 }", Params::None).unwrap();
	db
}

fn insert(db: &Database, ids: impl IntoIterator<Item = i32>) {
	let rows: Vec<String> = ids.into_iter().map(|id| format!("{{ id: {id}, n: 0 }}")).collect();
	db.command_as_root(&format!("INSERT app::t [{}]", rows.join(", ")), Params::None).unwrap();
	db.caught_up().unwrap();
}

fn subscribe(db: &Database, hydrate: Option<u64>, rows_max: Option<u64>) -> EphemeralSubscription {
	let rows = EphemeralSubscriptionRows {
		hydrate: hydrate.map(HydrateRows::new),
		rows_max: rows_max.map(RowsMax::new),
	};
	db.ephemeral_subscribe_as_root("from app::t", Params::None, rows).unwrap()
}

fn drained(sub: &EphemeralSubscription, commits: usize) -> Vec<(ChangeOp, Vec<i32>)> {
	sub.drain(commits)
		.iter()
		.map(|result_set| {
			let ids = result_set
				.to_rows()
				.iter()
				.map(|row| match row.iter().find(|(name, _)| name == "id") {
					Some((_, Value::Int32(id))) => *id,
					other => panic!("a row has no int32 id: {other:?}"),
				})
				.collect();
			(result_set.op.unwrap(), ids)
		})
		.collect()
}

#[test]
fn without_options_every_row_is_followed_with_the_three_old_ops() {
	// raptor's mirror follows whole tables this way, a server default of 25 here would empty it.
	let db = database();
	insert(&db, 1..=3);
	let sub = subscribe(&db, None, None);
	insert(&db, 4..=2_003);
	assert_eq!(drained(&sub, usize::MAX), vec![(ChangeOp::Insert, (4..=2_003).collect())]);
	db.command_as_root("UPDATE app::t { n: 1 } FILTER { id == 1 }", Params::None).unwrap();
	db.command_as_root("DELETE app::t FILTER { id == 4 }", Params::None).unwrap();
	db.caught_up().unwrap();
	assert_eq!(drained(&sub, usize::MAX), vec![(ChangeOp::Insert, vec![1]), (ChangeOp::Remove, vec![4])]);
}

#[test]
fn embedded_has_no_upper_limit_for_hydrate() {
	// The server limit protects against remote callers, the owner of the process needs none.
	let db = database();
	insert(&db, 1..=1_500);
	let sub = subscribe(&db, Some(1_400), None);
	assert_eq!(drained(&sub, usize::MAX), vec![(ChangeOp::Enter, (101..=1_500).rev().collect())]);
}

#[test]
fn embedded_limits_when_asked() {
	// The options must mean the same as over ws and grpc.
	let db = database();
	insert(&db, 1..=3);
	let sub = subscribe(&db, Some(1), Some(2));
	assert_eq!(drained(&sub, usize::MAX), vec![(ChangeOp::Enter, vec![3])]);
	insert(&db, 4..=5);
	assert_eq!(drained(&sub, usize::MAX), vec![(ChangeOp::Leave, vec![3]), (ChangeOp::Insert, vec![4, 5])]);
}

#[test]
fn embedded_refuses_zero() {
	// Zero was accepted here before while the servers refused it.
	let db = database();
	for (hydrate, rows_max) in [(Some(0), None), (None, Some(0))] {
		let rows = EphemeralSubscriptionRows {
			hydrate: hydrate.map(HydrateRows::new),
			rows_max: rows_max.map(RowsMax::new),
		};
		let error = db.ephemeral_subscribe_as_root("from app::t", Params::None, rows).err().unwrap();
		assert_eq!(error.0.code, "ESUBS_007");
	}
}

#[test]
fn drain_counts_commits_and_never_splits_one() {
	// Half a commit would let a reader see a LEAVE without the row that replaced it.
	let db = database();
	let sub = subscribe(&db, None, Some(1));
	insert(&db, 1..=2);
	insert(&db, [3]);
	assert_eq!(
		drained(&sub, 1),
		vec![(ChangeOp::Insert, vec![1]), (ChangeOp::Leave, vec![1]), (ChangeOp::Insert, vec![2])]
	);
	assert_eq!(drained(&sub, 1), vec![(ChangeOp::Leave, vec![2]), (ChangeOp::Insert, vec![3])]);
}

mod slow_tests {
	use super::*;

	#[test]
	fn a_commit_above_the_flow_batch_size_is_one_message() {
		// The flow engine cuts a change at 10,000 rows, otherwise a reader would see part of a commit as a
		// whole one.
		let db = database();
		insert(&db, [1]);
		let sub = subscribe(&db, Some(1), Some(1_000));
		assert_eq!(drained(&sub, 1), vec![(ChangeOp::Enter, vec![1])]);

		let mut statements: Vec<String> = (0..25)
			.map(|part| {
				let rows: Vec<String> = (0..1_000)
					.map(|row| format!("{{ id: {}, n: 0 }}", 2 + part * 1_000 + row))
					.collect();
				format!("INSERT app::t [{}]", rows.join(", "))
			})
			.collect();
		statements.push("UPDATE app::t { n: 1 } FILTER { id == 1 }".to_string());
		db.command_as_root(&statements.join("; "), Params::None).unwrap();
		db.caught_up().unwrap();

		let message = drained(&sub, 1);
		assert_eq!(drained(&sub, usize::MAX), vec![]);
		assert_eq!(message[0], (ChangeOp::Update, vec![1]));
		let inserted: Vec<i32> = message
			.iter()
			.filter(|(op, _)| *op == ChangeOp::Insert)
			.flat_map(|(_, ids)| ids.clone())
			.collect();
		assert_eq!(inserted, (2..=25_001).collect::<Vec<i32>>());
		let left = message
			.iter()
			.filter(|(op, _)| *op == ChangeOp::Leave)
			.map(|(_, ids)| ids.len())
			.sum::<usize>();
		assert_eq!(left, 24_001);
	}
}
