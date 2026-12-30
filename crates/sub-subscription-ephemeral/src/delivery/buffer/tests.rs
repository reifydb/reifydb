// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_transaction_api::staged::{StagedBatch, StagedCommit};
use reifydb_value::value::{
	Value,
	change_op::ChangeOp,
	system_columns::SystemColumn,
	value_type::{ValueType, field::FieldType},
};

use super::*;

type Sent = Vec<(ChangeOp, Vec<u64>)>;

fn layout() -> Arc<RowLayout> {
	Arc::new(
		RowLayout::overlay([
			("n".to_string(), FieldType::from(ValueType::Int32)),
			(SystemColumn::RowNumbers.name().to_string(), FieldType::from(ValueType::Uint64)),
		])
		.unwrap(),
	)
}

fn row_with(number: u64, time: i64, n: i32) -> HeldRow {
	HeldRow {
		age: HeldAge {
			time: Some(DateTime::from_millis(time)),
			row: RowNumber(number),
		},
		layout: layout(),
		row: Row::new(Default::default(), [Value::Int32(n), Value::Uint64(number)].into_iter().collect()),
	}
}

fn row(number: u64) -> HeldRow {
	row_with(number, number as i64, 0)
}

fn buffer(hydrate: Option<u64>, rows_max: Option<u64>) -> SubscriptionBuffer {
	SubscriptionBuffer::new(EphemeralSubscriptionRows {
		hydrate: hydrate.map(HydrateRows::new),
		rows_max: rows_max.map(RowsMax::new),
	})
}

fn sent(commit: StagedCommit) -> Sent {
	commit.into_iter()
		.map(
			|StagedBatch {
			         op,
			         layout,
			         rows,
			         ..
			 }| {
				let slot = layout
					.columns()
					.iter()
					.find(|column| column.name == SystemColumn::RowNumbers.name())
					.unwrap()
					.slot;
				let numbers = rows
					.iter()
					.map(|row| match row.value(slot) {
						Value::Uint64(number) => number,
						other => panic!("a row number holds {other:?}"),
					})
					.collect();
				(op, numbers)
			},
		)
		.collect()
}

fn commit(buffer: &mut SubscriptionBuffer, created: &[u64], deleted: &[u64], events: Vec<RowsEvent>) -> Sent {
	buffer.begin_commit(CommitRows {
		created: created.iter().copied().map(RowNumber).collect(),
		deleted: deleted.iter().copied().map(RowNumber).collect(),
	});
	sent(buffer.apply(events))
}

fn insert(buffer: &mut SubscriptionBuffer, numbers: &[u64]) -> Sent {
	let events = numbers.iter().map(|&number| RowsEvent::Appeared(row(number))).collect();
	commit(buffer, numbers, &[], events)
}

#[test]
fn a_commit_above_the_limit_arrives_in_chunks_and_skips_no_row() {
	// Cutting the commit to its newest rows would hide row 8 from the client forever.
	let mut buffer = buffer(None, Some(2));
	assert_eq!(insert(&mut buffer, &[6, 7]), vec![(ChangeOp::Insert, vec![6, 7])]);
	assert_eq!(
		insert(&mut buffer, &[8, 9, 10]),
		vec![
			(ChangeOp::Leave, vec![6, 7]),
			(ChangeOp::Insert, vec![8, 9]),
			(ChangeOp::Leave, vec![8]),
			(ChangeOp::Insert, vec![10]),
		]
	);
	assert_eq!(buffer.held(), 2);
}

#[test]
fn rows_of_a_commit_in_mixed_time_order_are_all_sent() {
	// Without the sort by age, row 3 would never reach the client.
	let mut buffer = buffer(None, Some(2));
	let events = [(1, 30), (2, 40), (3, 10)]
		.into_iter()
		.map(|(number, time)| RowsEvent::Appeared(row_with(number, time, 0)))
		.collect();
	assert_eq!(
		commit(&mut buffer, &[1, 2, 3], &[], events),
		vec![(ChangeOp::Insert, vec![3, 1]), (ChangeOp::Leave, vec![3]), (ChangeOp::Insert, vec![2]),]
	);
}

#[test]
fn a_client_never_holds_more_than_the_limit_inside_a_message() {
	// A client applies result sets in order, so every prefix of a message must respect the limit.
	for rows_max in 1..=5u64 {
		for size in 1..=17u64 {
			let mut buffer = buffer(None, Some(rows_max));
			let mut held: BTreeSet<u64> = BTreeSet::new();
			let mut seen: BTreeSet<u64> = BTreeSet::new();
			for round in 0..3 {
				let numbers: Vec<u64> = (round * size + 1..=(round + 1) * size).collect();
				for (op, rows) in insert(&mut buffer, &numbers) {
					for number in rows {
						match op {
							ChangeOp::Insert => {
								assert!(held.insert(number), "row {number} sent twice");
								seen.insert(number);
							}
							ChangeOp::Leave => assert!(
								held.remove(&number),
								"row {number} was not held"
							),
							other => panic!("inserts must not produce {other:?}"),
						}
					}
					assert!(held.len() as u64 <= rows_max, "limit {rows_max}, commit of {size}");
				}
			}
			assert_eq!(
				seen.len() as u64,
				3 * size,
				"limit {rows_max}, commit of {size}: a row was skipped"
			);
			assert_eq!(held.len(), buffer.held());
		}
	}
}

#[test]
fn a_changed_row_that_was_not_held_enters() {
	// Reported as an insert it would look like a newly created row.
	let mut buffer = buffer(None, Some(2));
	insert(&mut buffer, &[2, 3]);
	let changed = vec![RowsEvent::Changed(row_with(1, 100, 9))];
	assert_eq!(
		commit(&mut buffer, &[], &[], changed),
		vec![(ChangeOp::Leave, vec![2]), (ChangeOp::Enter, vec![1])]
	);
}

#[test]
fn a_row_the_filter_lets_in_or_out_enters_or_leaves() {
	// The flow says insert and remove here, but the commit neither created nor deleted the row.
	let mut buffer = buffer(None, Some(5));
	assert_eq!(commit(&mut buffer, &[], &[], vec![RowsEvent::Appeared(row(1))]), vec![(ChangeOp::Enter, vec![1])]);
	assert_eq!(commit(&mut buffer, &[], &[], vec![RowsEvent::Vanished(row(1))]), vec![(ChangeOp::Leave, vec![1])]);
}

#[test]
fn a_deleted_row_is_removed_only_when_it_is_held() {
	// A removal of a row the client dropped would make it delete something it does not know.
	let mut buffer = buffer(None, Some(1));
	insert(&mut buffer, &[1]);
	insert(&mut buffer, &[2]);
	assert!(commit(&mut buffer, &[], &[1], vec![RowsEvent::Vanished(row(1))]).is_empty());
	assert_eq!(
		commit(&mut buffer, &[], &[2], vec![RowsEvent::Vanished(row(2))]),
		vec![(ChangeOp::Remove, vec![2])]
	);
	assert_eq!(buffer.held(), 0, "no older row may move up");
}

#[test]
fn a_row_removed_and_added_again_in_one_commit_stays_held() {
	// Taking the new row before the removal would leave the client without the row.
	for rows_max in [Some(2), None] {
		let mut buffer = buffer(None, rows_max);
		insert(&mut buffer, &[1]);
		let events = vec![RowsEvent::Vanished(row(1)), RowsEvent::Appeared(row_with(1, 1, 7))];
		buffer.begin_commit(CommitRows {
			created: HashSet::from([RowNumber(1)]),
			deleted: HashSet::from([RowNumber(1)]),
		});
		let staged = buffer.apply(events);
		let StagedBatch {
			layout,
			rows,
			..
		} = staged.last().unwrap();
		assert_eq!(rows[0].value(layout.columns()[0].slot), Value::Int32(7));
		assert_eq!(sent(staged), vec![(ChangeOp::Remove, vec![1]), (ChangeOp::Insert, vec![1])]);
		assert_eq!(buffer.held(), 1);
	}
}

#[test]
fn a_leave_carries_the_values_last_sent() {
	// The values of the first insert would tell the client about a row state it already replaced.
	let mut buffer = buffer(None, Some(1));
	commit(&mut buffer, &[1], &[], vec![RowsEvent::Appeared(row_with(1, 1, 10))]);
	commit(&mut buffer, &[], &[], vec![RowsEvent::Changed(row_with(1, 2, 20))]);
	buffer.begin_commit(CommitRows {
		created: HashSet::from([RowNumber(3)]),
		deleted: HashSet::new(),
	});
	let commit = buffer.apply(vec![RowsEvent::Appeared(row(3))]);
	let StagedBatch {
		op,
		layout,
		rows,
		..
	} = &commit[0];
	assert_eq!(*op, ChangeOp::Leave);
	assert_eq!(rows[0].value(layout.columns()[0].slot), Value::Int32(20));
}

#[test]
fn a_late_row_older_than_all_held_ones_is_not_sent() {
	// Sending it would announce a row that leaves in the same message.
	let mut buffer = buffer(None, Some(2));
	insert(&mut buffer, &[10, 11]);
	let late = vec![RowsEvent::Appeared(row_with(12, 1, 0))];
	assert!(commit(&mut buffer, &[12], &[], late).is_empty());
	assert_eq!(buffer.held(), 2);
}

#[test]
fn a_late_row_is_sent_while_there_is_room() {
	// Comparing ages before the limit is reached would lose rows of an event time table.
	let mut buffer = buffer(None, Some(3));
	insert(&mut buffer, &[10, 11]);
	let late = vec![RowsEvent::Appeared(row_with(12, 1, 0))];
	assert_eq!(commit(&mut buffer, &[12], &[], late), vec![(ChangeOp::Insert, vec![12])]);
}

#[test]
fn equal_times_leave_by_row_number() {
	// Rows of one commit share their time, so without the tie break the choice would be random.
	let mut buffer = buffer(None, Some(2));
	let rows = |numbers: [u64; 2]| numbers.map(|n| RowsEvent::Appeared(row_with(n, 5, 0))).to_vec();
	commit(&mut buffer, &[1, 2], &[], rows([2, 1]));
	let third = vec![RowsEvent::Appeared(row_with(3, 5, 0))];
	assert_eq!(
		commit(&mut buffer, &[3], &[], third),
		vec![(ChangeOp::Leave, vec![1]), (ChangeOp::Insert, vec![3])]
	);
}

#[test]
fn changes_to_held_rows_come_before_new_rows() {
	// A leave ahead of the update would report an update for a row the client no longer holds.
	let mut buffer = buffer(None, Some(2));
	insert(&mut buffer, &[1, 2]);
	let events =
		vec![RowsEvent::Appeared(row(3)), RowsEvent::Changed(row_with(2, 20, 7)), RowsEvent::Vanished(row(1))];
	assert_eq!(
		commit(&mut buffer, &[3], &[1], events),
		vec![(ChangeOp::Remove, vec![1]), (ChangeOp::Update, vec![2]), (ChangeOp::Insert, vec![3]),]
	);
}

#[test]
fn without_a_limit_only_the_three_old_ops_are_sent() {
	// raptor's mirror follows whole tables and must never lose a row to a limit.
	let mut buffer = buffer(None, None);
	let many: Vec<u64> = (1..=3_000).collect();
	assert_eq!(insert(&mut buffer, &many), vec![(ChangeOp::Insert, many.clone())]);
	assert_eq!(
		commit(&mut buffer, &[], &[], vec![RowsEvent::Changed(row(5_000))]),
		vec![(ChangeOp::Insert, vec![5_000])]
	);
	assert_eq!(commit(&mut buffer, &[], &[], vec![RowsEvent::Vanished(row(7))]), vec![(ChangeOp::Remove, vec![7])]);
	assert_eq!(buffer.held(), 3_000);
}

#[test]
fn the_start_sends_the_first_rows_that_arrived_as_enter() {
	// The scan already runs newest first, so sorting or reversing here would pick the wrong rows.
	let mut buffer = buffer(Some(2), None);
	assert!(insert(&mut buffer, &[5]).is_empty(), "the start is sent as a whole");
	assert!(!buffer.start_is_full());
	insert(&mut buffer, &[4, 3]);
	assert!(buffer.start_is_full());
	assert_eq!(sent(buffer.finish_start()), vec![(ChangeOp::Enter, vec![5, 4])]);
	assert_eq!(buffer.held(), 2);
	assert_eq!(insert(&mut buffer, &[6]), vec![(ChangeOp::Leave, vec![4]), (ChangeOp::Insert, vec![6])]);
}

#[test]
fn the_start_forgets_a_row_the_flow_took_back() {
	// A take in the query replaces rows while it scans, a replaced row must not be sent.
	let mut buffer = buffer(Some(2), None);
	insert(&mut buffer, &[5, 4]);
	commit(&mut buffer, &[], &[], vec![RowsEvent::Appeared(row(1)), RowsEvent::Vanished(row(4))]);
	assert_eq!(sent(buffer.finish_start()), vec![(ChangeOp::Enter, vec![5, 1])]);
}

#[test]
fn a_smaller_rows_max_also_limits_the_start() {
	// Otherwise the first message would already break the limit.
	let mut buffer = buffer(Some(5), Some(2));
	insert(&mut buffer, &[5, 4, 3]);
	assert_eq!(sent(buffer.finish_start()), vec![(ChangeOp::Enter, vec![5, 4])]);
}

#[test]
fn a_larger_rows_max_leaves_room_after_the_start() {
	// With the limit taken from hydrate the first live row would push one out.
	let mut buffer = buffer(Some(1), Some(3));
	insert(&mut buffer, &[5, 4]);
	assert_eq!(sent(buffer.finish_start()), vec![(ChangeOp::Enter, vec![5])]);
	assert_eq!(insert(&mut buffer, &[6, 7]), vec![(ChangeOp::Insert, vec![6, 7])]);
	assert_eq!(buffer.held(), 3);
}

#[test]
fn every_sent_row_carries_its_own_row_number() {
	// Without the numbers, waiting commits cannot be merged, shifted by one, the wrong rows are.
	let numbers = |commit: StagedCommit| -> Vec<Vec<u64>> {
		commit.into_iter()
			.map(|batch| batch.numbers.expect("local rows").iter().map(|number| number.0).collect())
			.collect()
	};
	let events = |rows: &[u64]| rows.iter().map(|&number| RowsEvent::Appeared(row(number))).collect::<Vec<_>>();
	let mut limited = buffer(None, Some(2));
	assert_eq!(numbers(limited.apply(events(&[6, 7]))), [[6, 7]]);
	assert_eq!(numbers(limited.apply(events(&[8]))), [[6], [8]]);
	let mut unlimited = buffer(None, None);
	assert_eq!(numbers(unlimited.apply(events(&[6, 7]))), [[6, 7]]);
	let mut starting = buffer(Some(5), Some(5));
	starting.apply(events(&[6, 7]));
	assert_eq!(numbers(starting.finish_start()), [[6, 7]]);
}
