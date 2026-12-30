// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::{
		operator::{
			keyspace::{
				operator_queue::OPERATOR_QUEUES,
				row_ttl::RowTtlEntryKey,
				timer::{TimerWheelKey, timer_id},
			},
			state::KeyspaceId,
		},
		typed::direction::{Asc, TailBytes},
	},
	state::{
		row_ttl::{
			address::{BlockRow, RowAddress},
			block::Block,
		},
		timer::TimerKind,
		typed::SuffixBytes,
	},
};
use reifydb_store_api::operator::operator_queue::map::OperatorQueue;
use reifydb_value::value::{datetime::DateTime, partition::Partition, row_number::RowNumber};
use rusqlite::{Transaction, TransactionBehavior, params};

use crate::{
	operator_queue::{FrozenOperatorQueues, OperatorQueueFlush, OperatorQueueStore},
	persistent::{
		PersistentTier,
		sqlite::{
			SqlitePersistent,
			operator_queue::{drop_operator, table, write},
			tests::open,
		},
	},
};

const OP: OperatorId = OperatorId(7);
const OTHER: OperatorId = OperatorId(8);

fn row(body: &[u8]) -> EncodedPodRow {
	EncodedPodRow::new(body)
}

fn row_ttl_key(due: u64, row: u64) -> Vec<u8> {
	RowTtlEntryKey {
		due: Asc(DateTime::from_order(due)),
		first_row: Asc(RowNumber(row)),
	}
	.to_suffix_bytes()
}

fn block(due: u64, rows: &[u64]) -> EncodedPodRow {
	let due = DateTime::from_order(due);
	let mut rows = rows.iter().map(|row| BlockRow {
		row: RowNumber(*row),
		due,
		partition: None,
		address: RowAddress::Row,
	});
	let mut block = Block::of(due, rows.next().expect("a block holds a row"));
	for row in rows {
		block.put(row);
	}
	block.encode()
}

fn wheel_key(due: u64, kind: TimerKind, id: u8) -> Vec<u8> {
	TimerWheelKey {
		due: Asc(DateTime::from_order(due)),
		kind: Asc(kind),
		key: Asc(TailBytes::new(vec![id; 16])),
	}
	.to_suffix_bytes()
}

fn in_txn(store: &SqlitePersistent, body: impl FnOnce(&Transaction)) {
	// One immediate txn per call, like the flush txn, committed at the end.
	let guard = store.inner.conn.lock();
	let conn = guard.as_ref().expect("the test store is open");
	let txn = Transaction::new_unchecked(conn, TransactionBehavior::Immediate).expect("the test txn begins");
	body(&txn);
	txn.commit().expect("the test txn commits");
}

fn flush(queues: &OperatorQueueStore, store: &SqlitePersistent) {
	// Freeze, diff, write and settle, the flush actor's order with sqlite in the middle.
	let frozen = queues.freeze();
	let flushes: Vec<OperatorQueueFlush> = frozen.iter().flat_map(FrozenOperatorQueues::changes).collect();
	in_txn(store, |txn| write(txn, &flushes));
	queues.settle();
}

fn stored(store: &SqlitePersistent, queue: KeyspaceId) -> Vec<(i64, Vec<u8>, Vec<u8>)> {
	// Every row of one queue table in primary key order, read straight from sqlite.
	let spec = OPERATOR_QUEUES.iter().find(|spec| spec.id == queue).expect("a queue id");
	let guard = store.inner.conn.lock();
	let conn = guard.as_ref().expect("the test store is open");
	let mut statement = conn
		.prepare(&format!(
			r#"SELECT "operator", "key", "row" FROM "{}" ORDER BY "operator", "key""#,
			table(spec)
		))
		.expect("the queue table is readable");
	statement
		.query_map(params![], |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)))
		.expect("the queue table is readable")
		.map(|row| row.expect("a queue row decodes"))
		.collect()
}

fn keys_of(store: &SqlitePersistent, queue: KeyspaceId, operator: OperatorId) -> Vec<Vec<u8>> {
	stored(store, queue)
		.into_iter()
		.filter(|(stored, _, _)| *stored == operator.0 as i64)
		.map(|(_, key, _)| key)
		.collect()
}

fn loaded(store: &SqlitePersistent) -> OperatorQueueStore {
	// A fresh queue store filled from sqlite, as store open does before replay.
	let queues = OperatorQueueStore::default();
	queues.load(&PersistentTier::Sqlite(store.clone()));
	queues
}

#[test]
fn every_queue_has_its_table_named_after_the_queue() {
	// Names follow d7 / d8 / r38 (OPERATOR_QUEUE_ prefix) and must exist right after open.
	let store = open();
	let names: Vec<String> = OPERATOR_QUEUES.iter().map(table).collect();
	assert_eq!(
		names,
		vec![
			"operator_queue_rolling_age_out",
			"operator_queue_forget_pass",
			"operator_queue_tumbling_seal",
			"operator_queue_join_forget_due",
			"operator_queue_custom_managed_due",
			"operator_queue_row_ttl_entry",
			"operator_queue_cell_close",
			"operator_queue_forget_batch",
			"operator_queue_timer_wheel",
		]
	);
	for queue in OPERATOR_QUEUES {
		assert!(stored(&store, queue.id).is_empty(), "the {} table must exist and start empty", queue.name);
	}
}

#[test]
fn flush_then_load_gives_the_same_entries_order_and_unique_index() {
	// Boot rebuilds the queues from sqlite alone; any drift fires a timer twice or never.
	let store = open();
	let queues = OperatorQueueStore::default();
	for row_number in 0..50u64 {
		queues.push(
			OP,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			&row_ttl_key(10 + row_number % 5, row_number),
			block(10 + row_number % 5, &[row_number]),
		);
	}
	queues.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 1), row(b"t"));
	queues.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(90, TimerKind::Seal, 2), row(b"s"));
	queues.push(
		OTHER,
		KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL,
		&wheel_key(300, TimerKind::ForgetPass, 3),
		row(b"f"),
	);
	queues.push(OTHER, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(7, 1), block(7, &[1, 2]));
	flush(&queues, &store);
	queues.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 0));
	queues.push(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(150, TimerKind::Tick, 1), row(b"t"));
	queues.remove(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL, &wheel_key(100, TimerKind::Tick, 1));
	flush(&queues, &store);

	let reloaded = loaded(&store);
	for operator in [OP, OTHER] {
		for spec in OPERATOR_QUEUES {
			let before = queues.snapshot(operator, spec.id);
			let after = reloaded.snapshot(operator, spec.id);
			let walk = |queue: &OperatorQueue| {
				queue.leads()
					.iter()
					.flat_map(|(lead, tails)| {
						tails.iter().map(move |(tail, row)| {
							(
								lead.as_slice().to_vec(),
								tail.as_slice().to_vec(),
								row.clone(),
							)
						})
					})
					.collect::<Vec<_>>()
			};
			assert_eq!(
				walk(&after),
				walk(&before),
				"{} of operator {} drifted on load",
				spec.name,
				operator.0
			);
		}
	}
	let wheel = reloaded.snapshot(OP, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL);
	assert_eq!(wheel.unique_due(TimerKind::Tick, &timer_id(&[1; 16])), Some(DateTime::from_order(150)));
	assert_eq!(
		wheel.unique_due(TimerKind::Seal, &timer_id(&[2; 16])),
		None,
		"a non-unique kind never enters the map"
	);
	let other = reloaded.snapshot(OTHER, KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL);
	assert_eq!(other.unique_due(TimerKind::ForgetPass, &timer_id(&[3; 16])), Some(DateTime::from_order(300)));
	assert!(reloaded.has_wheel(OP) && reloaded.has_wheel(OTHER), "both loaded wheels must be marked");
	assert!(!reloaded.has_wheel(OperatorId(9)), "an operator with no wheel rows must not be marked");
	let mut before = queues.metrics();
	let mut after = reloaded.metrics();
	before.sort_by_key(|metric| (metric.operator, metric.queue));
	after.sort_by_key(|metric| (metric.operator, metric.queue));
	assert_eq!(after, before, "load must count entries and bytes like the pushes did");
	assert!(!reloaded.pending(), "a loaded queue is already durable, so nothing may be pending");
	assert!(reloaded.freeze().is_empty(), "a loaded queue must not be written back at the first flush");
}

#[test]
fn a_popped_lead_leaves_no_row_and_its_neighbours_stay() {
	// The prefix delete must take exactly the popped due bucket, not the leads around it.
	let store = open();
	let queues = OperatorQueueStore::default();
	for row_number in 0..826u64 {
		queues.push(
			OP,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			&row_ttl_key(10, row_number),
			block(10, &[row_number]),
		);
	}
	queues.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(9, 1), block(9, &[1]));
	queues.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(11, 0), block(11, &[0]));
	queues.push(OTHER, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 5), block(10, &[5]));
	flush(&queues, &store);

	for row_number in 0..826u64 {
		queues.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, row_number));
	}
	flush(&queues, &store);
	assert_eq!(
		keys_of(&store, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, OP),
		vec![row_ttl_key(9, 1), row_ttl_key(11, 0)]
	);
	assert_eq!(
		keys_of(&store, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, OTHER),
		vec![row_ttl_key(10, 5)],
		"the same due of another operator is another row"
	);
}

#[test]
fn a_live_key_between_popped_tails_survives_the_range_deletes() {
	// The range rule is checked in memory; this checks sqlite honours BETWEEN on the same bytes.
	let store = open();
	let queues = OperatorQueueStore::default();
	for row_number in 1..=5u64 {
		queues.push(
			OP,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			&row_ttl_key(10, row_number),
			block(10, &[row_number]),
		);
	}
	flush(&queues, &store);
	for row_number in [1u64, 2, 4, 5] {
		queues.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, row_number));
	}
	flush(&queues, &store);
	assert_eq!(keys_of(&store, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, OP), vec![row_ttl_key(10, 3)]);
}

#[test]
fn a_key_removed_and_pushed_again_in_one_flush_is_present_after_load() {
	// k3: keys pushed again are written after the deletes, so the last write wins on disk too.
	let store = open();
	let queues = OperatorQueueStore::default();
	for row_number in 1..=3u64 {
		queues.push(
			OP,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			&row_ttl_key(10, row_number),
			block(10, &[row_number]),
		);
	}
	flush(&queues, &store);
	for row_number in 1..=3u64 {
		queues.remove(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, row_number));
	}
	queues.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 2), block(10, &[2, 100]));
	queues.push(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &row_ttl_key(10, 3), block(10, &[3]));
	flush(&queues, &store);

	let reloaded = loaded(&store).snapshot(OP, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	assert_eq!(reloaded.entries(), 2);
	assert_eq!(reloaded.get(&row_ttl_key(10, 2)), Some(&block(10, &[2, 100])));
	assert_eq!(reloaded.get(&row_ttl_key(10, 3)), Some(&block(10, &[3])));
	assert!(reloaded.get(&row_ttl_key(10, 1)).is_none());
}

#[test]
fn dropping_an_operator_deletes_its_rows_in_every_queue_table() {
	// A dropped operator's queue rows would load at the next boot and fire for an operator that is gone.
	let store = open();
	let queues = OperatorQueueStore::default();
	for operator in [OP, OTHER] {
		for spec in OPERATOR_QUEUES {
			let (key, payload) = match spec.id {
				KeyspaceId::OPERATOR_QUEUE_TIMER_WHEEL => {
					(wheel_key(100, TimerKind::Seal, 1), row(b"x"))
				}
				KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY => (row_ttl_key(10, 1), block(10, &[1])),
				_ => (row_ttl_key(10, 1), row(b"x")),
			};
			queues.push(operator, spec.id, &key, payload);
		}
	}
	flush(&queues, &store);
	in_txn(&store, |txn| drop_operator(txn, OP));
	for spec in OPERATOR_QUEUES {
		assert!(keys_of(&store, spec.id, OP).is_empty(), "{} kept a row of the dropped operator", spec.name);
		assert_eq!(keys_of(&store, spec.id, OTHER).len(), 1, "{} lost a row of another operator", spec.name);
	}
}

#[test]
fn a_joined_block_loads_with_the_same_rows_and_counts_after_a_restart() {
	// a join moves a stored block to a new key, a missed delete brings the old rows back on the next start.
	let store = open();
	let queues = OperatorQueueStore::default();
	let queue = KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY;
	let due = DateTime::from_order(7);
	let pool = |id: u8| Partition::from_encoded(&[25, 9, 2, 0xff, 0xff, 0xff, id]);
	let member = |number: u64, id: u8| BlockRow {
		row: RowNumber(number),
		due,
		partition: Some(pool(id)),
		address: RowAddress::Row,
	};
	let mut block = Block::of(due, member(503, 1));
	queues.push(OP, queue, &row_ttl_key(7, 503), block.encode());
	flush(&queues, &store);
	block.put(member(502, 2));
	queues.remove(OP, queue, &row_ttl_key(7, 503));
	queues.push(OP, queue, &row_ttl_key(7, 502), block.encode());
	flush(&queues, &store);

	let live = queues.snapshot(OP, queue);
	let restarted = loaded(&store).snapshot(OP, queue);
	assert_eq!(keys_of(&store, queue, OP), vec![row_ttl_key(7, 502)]);
	assert_eq!(restarted.peek(Bound::Unbounded, 9), live.peek(Bound::Unbounded, 9));
	assert_eq!((restarted.entries(), restarted.rows()), (1, 2));
	assert_eq!([1, 2, 3].map(|id| restarted.holds(&pool(id))), [true, true, false]);
	assert_eq!(restarted.memory(), live.memory());
}
