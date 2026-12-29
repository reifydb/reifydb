// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_client::ChangeKind;
use reifydb_value::value::Value;

use crate::hydrate::{Fixture, Protocol, rows, run};

const ALL: &str = "from app::t";

macro_rules! over_both_protocols {
	($($case:ident),* $(,)?) => {
		mod ws {
			$(#[test] fn $case() { super::run(super::Protocol::Ws, super::$case); })*
		}
		mod grpc {
			$(#[test] fn $case() { super::run(super::Protocol::Grpc, super::$case); })*
		}
	};
}

over_both_protocols!(
	neither_option_starts_empty_and_holds_25,
	hydrate_sends_the_newest_created_rows,
	hydrate_is_the_limit_when_max_rows_is_missing,
	rows_max_above_hydrate_leaves_room,
	rows_max_below_hydrate_limits_the_start,
	rows_max_alone_starts_empty,
	zero_is_refused_for_both_options,
	fewer_rows_than_asked_is_no_error,
	numbers_above_the_server_limit_are_cut,
	hydrate_counts_rows_after_the_filter,
	a_row_that_crosses_the_filter_enters_and_leaves,
	a_big_commit_arrives_in_chunks_in_one_message,
	two_thousand_rows_with_a_limit_of_two_keep_the_subscription_open,
	more_than_a_hundred_waiting_commits_all_arrive,
	a_leave_carries_the_whole_row,
	no_older_row_moves_up_after_a_delete,
	take_moves_an_older_row_up,
);

async fn neither_option_starts_empty_and_holds_25(f: Fixture) {
	// Rows at the start would break clients that only listen for changes.
	f.insert(1..=3);
	let mut sub = f.subscribe(ALL, rows(None, None)).await;
	f.insert(4..=28);
	assert_eq!(sub.message().await, vec![(ChangeKind::Insert, (4..=28).collect())]);
	f.insert([29]);
	assert_eq!(sub.message().await, vec![(ChangeKind::Leave, vec![4]), (ChangeKind::Insert, vec![29])]);
	f.write("UPDATE app::t { n: 1 } FILTER { id == 1 }");
	assert_eq!(sub.message().await, vec![(ChangeKind::Leave, vec![5]), (ChangeKind::Enter, vec![1])]);
}

async fn hydrate_sends_the_newest_created_rows(f: Fixture) {
	// The start must match the query `take 2`, a later update of row 1 must not reorder it.
	f.insert(1..=5);
	f.write("UPDATE app::t { n: 9 } FILTER { id == 1 }");
	let mut sub = f.subscribe(ALL, rows(Some(2), None)).await;
	assert_eq!(sub.message().await, vec![(ChangeKind::Enter, vec![5, 4])]);
}

async fn hydrate_is_the_limit_when_max_rows_is_missing(f: Fixture) {
	// Falling back to the server default of 25 would let the client grow past what it asked for.
	f.insert(1..=3);
	let mut sub = f.subscribe(ALL, rows(Some(2), None)).await;
	assert_eq!(sub.message().await, vec![(ChangeKind::Enter, vec![3, 2])]);
	f.insert([4]);
	assert_eq!(sub.message().await, vec![(ChangeKind::Leave, vec![2]), (ChangeKind::Insert, vec![4])]);
}

async fn rows_max_above_hydrate_leaves_room(f: Fixture) {
	// Taking the limit from hydrate would push a row out although max_rows allows it.
	f.insert(1..=3);
	let mut sub = f.subscribe(ALL, rows(Some(1), Some(3))).await;
	assert_eq!(sub.message().await, vec![(ChangeKind::Enter, vec![3])]);
	f.insert([4, 5]);
	assert_eq!(sub.message().await, vec![(ChangeKind::Insert, vec![4, 5])]);
	f.insert([6]);
	assert_eq!(sub.message().await, vec![(ChangeKind::Leave, vec![3]), (ChangeKind::Insert, vec![6])]);
}

async fn rows_max_below_hydrate_limits_the_start(f: Fixture) {
	// Otherwise the very first message breaks the limit.
	f.insert(1..=5);
	let mut sub = f.subscribe(ALL, rows(Some(4), Some(2))).await;
	assert_eq!(sub.message().await, vec![(ChangeKind::Enter, vec![5, 4])]);
}

async fn rows_max_alone_starts_empty(f: Fixture) {
	// A limit must not turn the start on.
	f.insert(1..=3);
	let mut sub = f.subscribe(ALL, rows(None, Some(2))).await;
	f.insert([4]);
	assert_eq!(sub.message().await, vec![(ChangeKind::Insert, vec![4])]);
}

async fn zero_is_refused_for_both_options(f: Fixture) {
	// Zero would otherwise mean a subscription that can never hold a row.
	for (config, option) in [(rows(Some(0), None), "hydrate"), (rows(None, Some(0)), "max_rows")] {
		let error = f.try_subscribe(ALL, config).await.err().expect("zero must be refused");
		assert_eq!(error.0.code, "ESUBS_007");
		assert!(error.0.message.contains(option), "the error must name {option}: {}", error.0.message);
	}
}

async fn fewer_rows_than_asked_is_no_error(f: Fixture) {
	// hydrate is an upper bound, a small table is the normal case.
	f.insert(1..=2);
	let mut sub = f.subscribe(ALL, rows(Some(100), None)).await;
	assert_eq!(sub.message().await, vec![(ChangeKind::Enter, vec![2, 1])]);
}

async fn numbers_above_the_server_limit_are_cut(f: Fixture) {
	// Without the cut one client could make the server keep a copy of a whole table.
	f.insert(1..=1_100);
	let mut sub = f.subscribe(ALL, rows(Some(1_000_000), Some(1_000_000))).await;
	assert_eq!(sub.message().await, vec![(ChangeKind::Enter, (77..=1_100).rev().collect())]);
	f.insert([1_101]);
	assert_eq!(sub.message().await, vec![(ChangeKind::Leave, vec![77]), (ChangeKind::Insert, vec![1_101])]);
}

async fn hydrate_counts_rows_after_the_filter(f: Fixture) {
	// Counting scanned rows would send fewer rows than asked although more match.
	f.insert(1..=50);
	f.write("UPDATE app::t { n: 1 } FILTER { id <= 3 }");
	let mut sub = f.subscribe("from app::t | filter { n == 1 }", rows(Some(2), None)).await;
	assert_eq!(sub.message().await, vec![(ChangeKind::Enter, vec![3, 2])]);
}

async fn a_row_that_crosses_the_filter_enters_and_leaves(f: Fixture) {
	// The row was neither created nor deleted, so insert and remove would both be wrong.
	f.insert([1]);
	let mut sub = f.subscribe("from app::t | filter { n > 0 }", rows(None, Some(5))).await;
	f.write("UPDATE app::t { n: 1 } FILTER { id == 1 }");
	assert_eq!(sub.message().await, vec![(ChangeKind::Enter, vec![1])]);
	f.write("UPDATE app::t { n: 2 } FILTER { id == 1 }");
	assert_eq!(sub.message().await, vec![(ChangeKind::Update, vec![1])]);
	f.write("UPDATE app::t { n: 0 } FILTER { id == 1 }");
	assert_eq!(sub.message().await, vec![(ChangeKind::Leave, vec![1])]);
}

async fn a_big_commit_arrives_in_chunks_in_one_message(f: Fixture) {
	// Two messages would show half a commit, and cutting to the newest rows would hide row 8.
	f.insert([6, 7]);
	let mut sub = f.subscribe(ALL, rows(Some(2), None)).await;
	assert_eq!(sub.message().await, vec![(ChangeKind::Enter, vec![7, 6])]);
	f.insert([8, 9, 10]);
	assert_eq!(
		sub.message().await,
		vec![
			(ChangeKind::Leave, vec![6, 7]),
			(ChangeKind::Insert, vec![8, 9]),
			(ChangeKind::Leave, vec![8]),
			(ChangeKind::Insert, vec![10])
		]
	);
}

async fn two_thousand_rows_with_a_limit_of_two_keep_the_subscription_open(f: Fixture) {
	// Counting chunks instead of commits passes the queue size of 1,024 and closes the subscription.
	let mut sub = f.subscribe(ALL, rows(None, Some(2))).await;
	f.insert(1..=2_000);
	let message = sub.message().await;
	let inserted: Vec<i32> = message
		.iter()
		.filter(|(kind, _)| *kind == ChangeKind::Insert)
		.flat_map(|(_, ids)| ids.clone())
		.collect();
	assert_eq!(inserted, (1..=2_000).collect::<Vec<i32>>());
	f.insert([2_001]);
	assert_eq!(sub.message().await, vec![(ChangeKind::Leave, vec![1_999]), (ChangeKind::Insert, vec![2_001])]);
}

async fn more_than_a_hundred_waiting_commits_all_arrive(f: Fixture) {
	// The poller takes 100 entries per wake, without a second round the rest waits for the next commit.
	let mut sub = f.subscribe(ALL, rows(None, Some(1_000))).await;
	for id in 1..=350 {
		f.insert([id]);
	}
	let mut seen: HashSet<i32> = HashSet::new();
	while seen.len() < 350 {
		for (kind, ids) in sub.message().await {
			assert_eq!(kind, ChangeKind::Insert);
			seen.extend(ids);
		}
	}
}

async fn a_leave_carries_the_whole_row(f: Fixture) {
	// The commit did not touch this row, so its values come from what the server kept.
	f.insert([1]);
	let mut sub = f.subscribe(ALL, rows(Some(1), None)).await;
	sub.message().await;
	f.write("UPDATE app::t { n: 7 } FILTER { id == 1 }");
	assert_eq!(sub.message().await, vec![(ChangeKind::Update, vec![1])]);
	f.insert([2]);
	let result_sets = sub.result_sets().await.expect("no message arrived in time");
	assert_eq!(result_sets[0].kind, ChangeKind::Leave);
	let row = &result_sets[0].result_set.to_rows()[0];
	assert!(row.contains(&("id".to_string(), Value::Int32(1))), "{row:?}");
	assert!(row.contains(&("n".to_string(), Value::Int32(7))), "the last sent values must arrive: {row:?}");
	assert_eq!(row.len(), result_sets[1].result_set.to_rows()[0].len(), "all ops must have the same columns");
}

async fn no_older_row_moves_up_after_a_delete(f: Fixture) {
	// max_rows is an upper bound, the next message must be about the new row only.
	f.insert(1..=5);
	let mut sub = f.subscribe(ALL, rows(Some(2), None)).await;
	sub.message().await;
	f.write("DELETE app::t FILTER { id == 5 }");
	assert_eq!(sub.message().await, vec![(ChangeKind::Remove, vec![5])]);
	f.insert([6]);
	assert_eq!(sub.message().await, vec![(ChangeKind::Insert, vec![6])]);
}

async fn take_moves_an_older_row_up(f: Fixture) {
	// Stopping the scan at two rows would leave take without the rows it needs later.
	f.insert(1..=5);
	let mut sub = f.subscribe("from app::t | take 2", rows(Some(2), None)).await;
	sub.message().await;
	f.write("DELETE app::t FILTER { id == 5 }");
	let mut message = sub.message().await;
	message.sort_by_key(|(_, ids)| ids[0]);
	assert_eq!(message, vec![(ChangeKind::Enter, vec![3]), (ChangeKind::Remove, vec![5])]);
}
