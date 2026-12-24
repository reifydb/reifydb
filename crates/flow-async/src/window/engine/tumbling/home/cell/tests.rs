// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, slice::from_ref};

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::decode};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::state::{GroupStateKey, group::GroupId, group_key::IntoGroupStateKey},
	state::timer::StateStore,
};
use reifydb_value::{util::hash::Hash128, value::row_number::RowNumber};

use crate::{
	factory::coord::event_coord_at_millis,
	operator::state::{seal::coord::Coord, tests::MockStore},
	window::{
		accumulator::{
			AccumulatorOp, CountedAccumulator, WindowAccumulator,
			tests::{SumAccumulator, events},
		},
		coord::ByDateTime,
		engine::{
			KeyspaceFamily, WindowStateKey,
			config::WindowEngineConfig,
			tumbling::{
				TumblingBuckets, TumblingEngine, WindowSlot,
				home::{
					SlotHome,
					cell::{Cell, cell_key, stored::StoredCell},
				},
			},
		},
		span::WindowSpan,
	},
};

const SHORT: OperatorId = OperatorId(11);
const LONG: OperatorId = OperatorId(12);
const PAIR: u32 = 7;
const ONE_SECTION: &str = "0100010b808080808080808080010101000a0101";

type Engine = TumblingEngine<u32, ByDateTime, SumAccumulator>;

struct Member {
	state: OperatorId,
	engine: Engine,
	store: MockStore,
}

fn member(state: OperatorId) -> Member {
	Member {
		state,
		engine: TumblingEngine::new(WindowEngineConfig::builder().build()),
		store: MockStore::default(),
	}
}

fn hex(bytes: &[u8]) -> String {
	bytes.iter().map(|byte| format!("{byte:02x}")).collect()
}

fn order(start_ms: i64) -> u64 {
	event_coord_at_millis(start_ms).to_order()
}

fn window_id(start_ms: i64) -> GroupId {
	GroupId::window(Hash128(u128::from(PAIR)), order(start_ms))
}

fn slot(group: &u32, start: ByDateTime) -> (GroupId, EncodedKey) {
	(GroupId::window(Hash128(u128::from(*group)), start.to_order()), EncodedKey::new(Vec::new()))
}

fn pair_key() -> GroupStateKey {
	cell_key(KeyspaceFamily::Host, Hash128(u128::from(PAIR)), &EncodedKey::new(Vec::new()))
}

fn home(node: &mut MockStore) -> SlotHome<SumAccumulator> {
	let mut home = SlotHome::cell(KeyspaceFamily::Host, Some(LONG));
	home.preload(node, [(Hash128(u128::from(PAIR)), EncodedKey::new(Vec::new()))]).expect("the cell preloads");
	home
}

fn fold(home: &mut SlotHome<SumAccumulator>, member: &mut Member, start_ms: i64, add: i64) -> Vec<Option<i64>> {
	let mut buckets: TumblingBuckets<u32, ByDateTime, Vec<i64>> = BTreeMap::new();
	let span = WindowSpan::new(event_coord_at_millis(start_ms), event_coord_at_millis(start_ms + 1));
	buckets.insert((PAIR, span), events([(AccumulatorOp::Add, add)]));
	let Member {
		state,
		engine,
		store,
	} = member;
	home.lend(*state, engine, |engine| {
		let results = engine
			.apply(store, buckets, &[(PAIR, span)], slot, SumAccumulator::default)
			.expect("the member folds its window");
		if !engine.opened().is_empty() {
			engine.index_opened(store, &[(order(start_ms), window_id(start_ms))])
				.expect("the window is indexed");
		}
		results.into_iter().map(|result| Some(result.value)).collect()
	})
}

fn seal(home: &mut SlotHome<SumAccumulator>, member: &mut Member, through_ms: i64) -> Vec<GroupId> {
	let Member {
		state,
		engine,
		store,
	} = member;
	home.lend(*state, engine, |engine| {
		engine.seal_due_within(store, order(through_ms), usize::MAX).expect("the member seals its due windows")
	})
}

fn close(node: &mut MockStore, sealed_below: &[(OperatorId, u64)]) {
	let mut home: SlotHome<SumAccumulator> = SlotHome::cell(KeyspaceFamily::Host, Some(LONG));
	for (member, below) in sealed_below {
		home.seal_member_below(*member, *below);
	}
	home.close_scanned::<ByDateTime>(node).expect("the queued cells close");
}

fn stored_cell(node: &mut MockStore) -> Option<Cell<SumAccumulator>> {
	node.state_get(from_ref(&pair_key()))
		.expect("the node store reads")
		.pop()
		.flatten()
		.map(|row| decode::<StoredCell<SumAccumulator>>(&row).expect("a cell row decodes").into_cell())
}

fn sections(node: &mut MockStore) -> Vec<(OperatorId, u64, Option<i64>)> {
	stored_cell(node)
		.map(|cell| {
			cell.sections
				.iter()
				.map(|section| (section.member, section.start, section.slot.acc.finalize()))
				.collect()
		})
		.unwrap_or_default()
}

fn plain_row(member: &mut Member, start_ms: i64) -> bool {
	let key = (&WindowStateKey::new(KeyspaceFamily::Host, window_id(start_ms), EncodedKey::new(Vec::new())))
		.into_group_state_key();
	member.store.state_get(from_ref(&key)).expect("the member store reads").pop().flatten().is_some()
}

#[test]
fn two_members_touching_one_pair_in_one_batch_both_keep_their_update() {
	// Without one shared cell per call the second member's write replaces the first member's section.
	let mut node = MockStore::default();
	let (mut short, mut long) = (member(SHORT), member(LONG));

	let mut cells = home(&mut node);
	assert_eq!(fold(&mut cells, &mut short, 0, 5), [Some(5)]);
	assert_eq!(fold(&mut cells, &mut long, 0, 7), [Some(7)]);
	assert!(stored_cell(&mut node).is_none(), "a cell must not reach the store before the flush");
	cells.flush(&mut node).expect("the cell flushes");
	assert_eq!(sections(&mut node), [(SHORT, order(0), Some(5)), (LONG, order(0), Some(7))]);
	assert!(!plain_row(&mut short, 0) && !plain_row(&mut long, 0), "a cell member must write no plain slot row");

	let mut cells = home(&mut node);
	assert_eq!(fold(&mut cells, &mut long, 0, 1), [Some(8)]);
	assert_eq!(fold(&mut cells, &mut short, 0, 1), [Some(6)]);
	cells.flush(&mut node).expect("the cell flushes");
	assert_eq!(sections(&mut node), [(SHORT, order(0), Some(6)), (LONG, order(0), Some(8))]);
}

#[test]
fn a_cell_row_keeps_its_pinned_layout() {
	// Without this pin a changed cell layout is read back as garbage from rows written before the change.
	let mut node = MockStore::default();
	let mut short = member(SHORT);
	let mut cells = home(&mut node);
	fold(&mut cells, &mut short, 0, 5);
	cells.flush(&mut node).expect("the cell flushes");
	assert_eq!(hex(pair_key().as_slice()), "fffffffffffffffffffffffffffffffffffffffffffffff8f5");
	let row = node.state_get(from_ref(&pair_key())).unwrap().pop().flatten().expect("the cell row");
	assert_eq!(hex(row.as_slice()), ONE_SECTION);
}

#[test]
fn the_cell_of_a_pair_that_keeps_trading_stays_bounded() {
	// Fails when a rollover keeps the older section: the cell grows by one section per window forever.
	let mut node = MockStore::default();
	let (mut short, mut long) = (member(SHORT), member(LONG));
	for window in 0..40 {
		let mut cells = home(&mut node);
		fold(&mut cells, &mut short, window, 1);
		fold(&mut cells, &mut long, 0, 1);
		cells.flush(&mut node).expect("the cell flushes");
		let mut held: Vec<(OperatorId, u64)> =
			sections(&mut node).iter().map(|(member, start, _)| (*member, *start)).collect();
		held.sort_unstable();
		assert_eq!(
			held,
			[(SHORT, order(window)), (LONG, order(0))],
			"window {window}: the cell must hold the newest window of each member only"
		);
		assert!(
			(0..window).all(|older| plain_row(&mut short, older)),
			"window {window}: every older open window must live on as a plain row of its member"
		);
	}
}

#[test]
fn the_longest_members_seal_deletes_a_cell_with_no_open_section() {
	// Without this delete a pair that stops trading leaves its cell row behind for good.
	let mut node = MockStore::default();
	let (mut short, mut long) = (member(SHORT), member(LONG));
	let mut cells = home(&mut node);
	fold(&mut cells, &mut short, 0, 5);
	fold(&mut cells, &mut long, 0, 7);
	cells.flush(&mut node).expect("the cell flushes");

	let mut cells = SlotHome::cell(KeyspaceFamily::Host, Some(LONG));
	cells.seal_member_below(SHORT, order(1));
	assert_eq!(seal(&mut cells, &mut long, 0), [window_id(0)]);
	cells.flush(&mut node).expect("the cell flushes");
	close(&mut node, &[(SHORT, order(1)), (LONG, order(1))]);
	assert!(stored_cell(&mut node).is_none(), "every section sealed, the cell row must be gone");
}

#[test]
fn the_longest_members_seal_keeps_a_cell_that_still_holds_an_open_section() {
	// Without the per member check the longest member's seal deletes a window another member still has open.
	let mut node = MockStore::default();
	let (mut short, mut long) = (member(SHORT), member(LONG));
	let mut cells = home(&mut node);
	fold(&mut cells, &mut short, 0, 5);
	fold(&mut cells, &mut short, 9, 3);
	fold(&mut cells, &mut long, 0, 7);
	cells.flush(&mut node).expect("the cell flushes");

	let mut cells = SlotHome::cell(KeyspaceFamily::Host, Some(LONG));
	cells.seal_member_below(SHORT, order(1));
	seal(&mut cells, &mut long, 0);
	cells.flush(&mut node).expect("the cell flushes");
	let before = sections(&mut node);
	assert!(before.contains(&(SHORT, order(9), Some(3))), "precondition: the short window is open");
	close(&mut node, &[(SHORT, order(1)), (LONG, order(1))]);
	assert_eq!(sections(&mut node), before, "a cell with an open window must be left as it was");

	let mut cells = SlotHome::cell(KeyspaceFamily::Host, Some(LONG));
	seal(&mut cells, &mut long, 0);
	cells.flush(&mut node).expect("the cell flushes");
	close(&mut node, &[(LONG, order(1))]);
	assert_eq!(sections(&mut node), before, "a member with no known seal threshold must keep its sections");
}

#[test]
fn a_shorter_members_seal_neither_reads_nor_rewrites_the_cell() {
	// Without this every member's seal sweeps and rewrites the cells of its due pairs, once per member.
	let mut node = MockStore::default();
	let (mut short, mut long) = (member(SHORT), member(LONG));
	let mut cells = home(&mut node);
	fold(&mut cells, &mut short, 0, 5);
	fold(&mut cells, &mut long, 0, 7);
	cells.flush(&mut node).expect("the cell flushes");
	let before = sections(&mut node);
	let reads = node.range_reads();

	let mut cells = SlotHome::cell(KeyspaceFamily::Host, Some(LONG));
	assert_eq!(seal(&mut cells, &mut short, 0), [window_id(0)]);
	cells.flush(&mut node).expect("the cell flushes");
	close(&mut node, &[(SHORT, order(1))]);
	assert_eq!(node.range_reads(), reads, "a shorter member's seal must not sweep the node's cells");
	assert_eq!(sections(&mut node), before, "a shorter member's seal must leave the cell as it was");

	let mut cells = SlotHome::cell(KeyspaceFamily::Host, Some(LONG));
	seal(&mut cells, &mut long, 0);
	cells.flush(&mut node).expect("the cell flushes");
	close(&mut node, &[(SHORT, order(1)), (LONG, order(1))]);
	assert!(node.range_reads() > reads, "the longest member's seal must sweep the cells of its due pairs");
}

#[test]
fn a_cell_refuses_a_window_whose_pair_was_never_preloaded() {
	// Without this a slot of an unloaded cell reads as absent and its write replaces the stored cell.
	let mut node = MockStore::default();
	let mut short = member(SHORT);
	let mut cells = home(&mut node);
	fold(&mut cells, &mut short, 0, 5);
	cells.flush(&mut node).expect("the cell flushes");

	let mut cells = SlotHome::<SumAccumulator>::cell(KeyspaceFamily::Host, Some(LONG));
	let address = WindowStateKey::new(KeyspaceFamily::Host, window_id(0), EncodedKey::new(Vec::new()));
	cells.seat(SHORT);
	assert!(cells.open(&mut short.store, from_ref(&address)).is_err());
}

#[test]
fn an_older_window_put_in_a_slot_batch_is_what_a_later_load_of_that_slot_reads() {
	// Without the older row cache write, a load after a put reads the row as it was before the batch.
	let mut node = MockStore::default();
	let mut long = member(LONG);
	let mut cells = home(&mut node);
	cells.seat(LONG);
	let keys = [0, 60_000]
		.map(|start| WindowStateKey::new(KeyspaceFamily::Host, window_id(start), EncodedKey::new(Vec::new())));
	cells.open(&mut long.store, &keys).expect("the slot batch opens");
	assert!(
		cells.load(0).expect("the older slot loads").is_none(),
		"precondition: the older window has no row yet"
	);

	let window = WindowSlot {
		row: Some(RowNumber(7)),
		first_time: long.store.batch_time(),
		acc: CountedAccumulator::new(SumAccumulator::default()),
		extra: (),
	};
	cells.put(0, window).expect("the older window is put");

	let read = cells.load(0).expect("the older slot loads").and_then(|window| window.row);
	assert_eq!(read, Some(RowNumber(7)), "a load after a put must read the window that was put");
	cells.close(&mut long.store).expect("the slot batch closes");
	cells.flush(&mut node).expect("the cell flushes");
	assert!(plain_row(&mut long, 0), "an older window must be written as a plain row of its member");
}
