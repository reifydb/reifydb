// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	ops::{Bound, Range},
	panic::{self, AssertUnwindSafe},
	sync::{Arc, atomic::Ordering, mpsc},
	thread,
	time::Duration as StdDuration,
};

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::flow::{FlowId, OperatorId},
		operator::FlowCheckpoint,
		store::WalFloorCheckpoint,
	},
	key::{
		operator::{
			keyspace::{
				join::{JoinLeft, JoinRight},
				row_ttl::RowTtlEntryKey,
			},
			state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
		},
		typed::direction::Asc,
	},
	state::typed::{SuffixBytes, typed_key},
};
use reifydb_runtime::sync::mutex::Mutex;
use reifydb_value::{
	byte_size::ByteSize,
	error::ValueError,
	util::hash::Hash128,
	value::{datetime::DateTime, duration::Duration, row_number::RowNumber},
};
use reifydb_wal::lsn::Lsn;

use super::{LOCAL_LOW_WATER_PERCENT, STARVATION_FLUSHES};
use crate::{
	actor::Waker,
	error::StoreOperatorError,
	operator_queue::OperatorQueueStore,
	persistent::{
		Fetch, PersistentTier,
		testing::{ApplyOutcome, NoFaults, PersistentHooks, TestingPersistent},
	},
	range::{OperatorRangeTier, RangeSink, tiers::RangeKeyspaceMetrics},
	resident::{Resident, ResidentLimits, invalidate_flushed},
	store::tests::next_lsn,
	types::{BufferedState, DropMarker, FlushBatch, OperatorWrite, StagedWrite},
};

const OP_A: OperatorId = OperatorId(1);
const OP_B: OperatorId = OperatorId(2);
const FLOW_A: FlowId = FlowId(101);
const FLOW_B: FlowId = FlowId(102);

impl Resident {
	fn dirty_entries(&self) -> usize {
		let mut total = 0usize;
		for operator in self.shared.operators() {
			let Some(slot) = self.shared.slot(operator) else {
				continue;
			};
			total = total.saturating_add(slot.inner.lock().buckets.dirty_count());
		}
		total
	}
}

fn insert(operator: OperatorId, name: &str, value: &str) -> OperatorWrite {
	OperatorWrite::Insert {
		operator,
		key: GroupStateKey::bound_unchecked(key(name)),
		post: row(value),
	}
}

fn write_in_flow(buffer: &Resident, flow: FlowId, version: u64, writes: &[OperatorWrite]) {
	buffer.apply_batch_with_checkpoints(writes, &[(flow, checkpoint_at(version))], &[], &[], None);
}

fn operators_of(batch: &FlushBatch) -> Vec<OperatorId> {
	let mut seen: Vec<OperatorId> = batch.writes.iter().map(|(operator, _, _)| *operator).collect();
	seen.sort_unstable();
	seen.dedup();
	seen
}

fn row_number_of(name: &str) -> RowNumber {
	let mut bytes = [0u8; 8];
	for (slot, byte) in bytes.iter_mut().zip(name.as_bytes()) {
		*slot = *byte;
	}
	RowNumber(u64::from_be_bytes(bytes))
}

fn key_in(group: u128, name: &str) -> EncodedKey {
	typed_key::<JoinLeft>(GroupId::hashed(Hash128(group)), &Asc(row_number_of(name))).into_encoded()
}

fn key(name: &str) -> EncodedKey {
	key_in(7, name)
}

fn right_key_in(group: u128, name: &str) -> EncodedKey {
	typed_key::<JoinRight>(GroupId::hashed(Hash128(group)), &Asc(row_number_of(name))).into_encoded()
}

fn state_key(tail: &str) -> EncodedKey {
	key_in(9, tail)
}

fn row(body: &str) -> EncodedPodRow {
	EncodedPodRow::new(body.as_bytes())
}

fn set(buffer: &Resident, operator: OperatorId, key: EncodedKey, row: EncodedPodRow) {
	buffer.apply_batch_with_checkpoints(
		&[OperatorWrite::Replace {
			operator,
			key: GroupStateKey::from_framed(key).expect("test keys are framed operator state keys"),
			post: row,
		}],
		&[],
		&[],
		&[],
		Some(next_lsn()),
	);
}

fn remove(buffer: &Resident, operator: OperatorId, key: EncodedKey) {
	buffer.apply_batch_with_checkpoints(
		&[OperatorWrite::Remove {
			operator,
			key: GroupStateKey::from_framed(key).expect("test keys are framed operator state keys"),
		}],
		&[],
		&[],
		&[],
		Some(next_lsn()),
	);
}

fn body(row: &Option<EncodedPodRow>) -> String {
	row_body(row.as_ref().expect("the slot must carry a row"))
}

fn written<'a>(batch: &'a FlushBatch, operator: OperatorId, key: &EncodedKey) -> Option<&'a StagedWrite> {
	batch.writes
		.iter()
		.find(|(candidate, staged, _)| *candidate == operator && staged.as_encoded() == key)
		.map(|(_, _, write)| write)
}

fn staged_body(write: &StagedWrite) -> String {
	match write {
		StagedWrite::Set(row) => row_body(row),
		StagedWrite::Remove => String::new(),
	}
}

fn row_body(row: &EncodedPodRow) -> String {
	String::from_utf8(row.body().to_vec()).expect("test bodies are utf8")
}

fn entry_bytes(_key_body: &str, row_body: &str) -> ByteSize {
	let group = size_of::<GroupId>();
	let suffix = size_of::<Asc<RowNumber>>();
	ByteSize::from_bytes((group + suffix + row(row_body).bytes().len()) as u64)
}

fn resident_bytes(buffer: &Resident) -> ByteSize {
	buffer.resident_bytes()
}

fn dirty_entries_of(buffer: &Resident, operator: OperatorId) -> usize {
	buffer.shared().slot(operator).map_or(0, |slot| slot.inner.lock().buckets.dirty_count())
}

fn flushing(buffer: &Resident) -> bool {
	buffer.shared().global.lock().flushing
}

fn live_rows(buffer: &Resident, operator: OperatorId) -> Vec<(EncodedKey, String)> {
	buffer.state_page_shadowed(operator, Bound::Unbounded, Bound::Unbounded, 64)
		.items
		.into_iter()
		.filter_map(|(key, row)| row.map(|row| (key.into_encoded(), row_body(&row))))
		.collect()
}

fn any_in_flight(buffer: &Resident) -> bool {
	buffer.flushing_entries() > 0
}

#[test]
fn a_removed_key_reads_back_as_a_tombstone_not_as_absent() {
	let buffer = Resident::new();

	assert_eq!(
		buffer.lookup_state(OP_A, &key("k")),
		BufferedState::Absent,
		"a key no layer has seen must report as unknown so the read continues to sqlite"
	);

	set(&buffer, OP_A, key("k"), row("v"));
	let BufferedState::Row(found) = buffer.lookup_state(OP_A, &key("k")) else {
		panic!("the live layer knows the key it just wrote")
	};
	assert_eq!(row_body(&found), "v", "the buffer must hand back the row that was written, not a stale one");

	remove(&buffer, OP_A, key("k"));
	assert_eq!(
		buffer.lookup_state(OP_A, &key("k")),
		BufferedState::Tombstone,
		"a removed key must read as a tombstone; reporting it unknown would send the read to sqlite \
		 and resurrect the deleted row"
	);
}

#[test]
fn checkpoints_distinguish_a_delete_from_a_never_written_flow() {
	let buffer = Resident::new();

	assert!(
		buffer.lookup_checkpoint(FlowId(7)).is_none(),
		"an unwritten flow must be unknown so the read falls back to the durable checkpoint"
	);

	buffer.record_checkpoint_set(FlowId(7), checkpoint_at(42));
	assert_eq!(
		buffer.lookup_checkpoint(FlowId(7)),
		Some(Some(checkpoint_at(42))),
		"the buffered checkpoint must win over anything still in sqlite"
	);

	buffer.record_checkpoint_delete(FlowId(7));
	assert_eq!(
		buffer.lookup_checkpoint(FlowId(7)),
		Some(None),
		"a deleted checkpoint must be a definitive miss, otherwise a dropped flow resumes from a \
		 stale version"
	);
}

#[test]
fn taken_entries_stay_readable_across_the_flush() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("k"), row("v"));
	remove(&buffer, OP_A, key("gone"));
	buffer.record_checkpoint_set(FlowId(3), checkpoint_at(9));

	let batch = buffer.take_for_flush().expect("a non-empty live batch must be handed to the flusher");
	assert_eq!(batch.writes.len(), 2, "both the write and the tombstone belong to the taken batch");

	let BufferedState::Row(found) = buffer.lookup_state(OP_A, &key("k")) else {
		panic!("the taken row must stay readable")
	};
	assert_eq!(
		row_body(&found),
		"v",
		"dropping the taken row would let a concurrent read fall through to sqlite and observe the \
		 pre-flush value"
	);
	assert_eq!(
		buffer.lookup_state(OP_A, &key("gone")),
		BufferedState::Tombstone,
		"a taken tombstone must stay a tombstone until the delete is durable"
	);
	assert_eq!(
		buffer.lookup_checkpoint(FlowId(3)),
		Some(Some(checkpoint_at(9))),
		"the checkpoint is only durable once its transaction commits"
	);

	buffer.settle_flush(batch);

	let BufferedState::Row(found) = buffer.lookup_state(OP_A, &key("k")) else {
		panic!("a settled row must stay readable from memory")
	};
	assert_eq!(
		row_body(&found),
		"v",
		"a settled row stays resident and keeps answering; dropping it on settle is the read \
		 amplification this tier exists to remove"
	);
	assert_eq!(
		buffer.lookup_state(OP_A, &key("gone")),
		BufferedState::Tombstone,
		"a settled tombstone matches the row sqlite no longer holds, so it may keep answering"
	);
	assert!(buffer.lookup_checkpoint(FlowId(3)).is_none());
	assert_eq!(buffer.dirty_entries(), 0, "a settled entry matches sqlite and must not be rewritten");
	assert_eq!(
		buffer.flushing_entries(),
		0,
		"the settle must clear every staged mark, otherwise the next take re-arms the batch"
	);
}

#[test]
fn a_live_write_shadows_the_same_key_in_the_in_flight_batch() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("k"), row("old"));
	set(&buffer, OP_A, key("doomed"), row("old"));
	buffer.take_for_flush().expect("the seeded batch must be takeable");

	set(&buffer, OP_A, key("k"), row("new"));
	remove(&buffer, OP_A, key("doomed"));

	let BufferedState::Row(found) = buffer.lookup_state(OP_A, &key("k")) else {
		panic!("the live write must be visible")
	};
	assert_eq!(row_body(&found), "new", "the live layer must win over the older in-flight value");
	assert_eq!(
		buffer.lookup_state(OP_A, &key("doomed")),
		BufferedState::Tombstone,
		"a live tombstone must hide the in-flight value, otherwise a delete is silently undone"
	);
}

#[test]
fn a_state_page_is_ordered_operator_scoped_and_serves_the_latest_write() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("a"), row("flushing-a"));
	set(&buffer, OP_A, key("b"), row("flushing-b"));
	set(&buffer, OP_A, key("c"), row("flushing-c"));
	set(&buffer, OP_B, key("b"), row("other-operator"));
	buffer.take_for_flush().expect("the seeded batch must be takeable");

	set(&buffer, OP_A, key("b"), row("live-b"));
	remove(&buffer, OP_A, key("c"));
	set(&buffer, OP_A, key("d"), row("live-d"));

	let all = buffer.state_page(OP_A, Bound::Unbounded, Bound::Unbounded, usize::MAX).items;
	let keys: Vec<Vec<u8>> = all.iter().map(|(k, _)| k.as_slice().to_vec()).collect();
	assert_eq!(
		keys,
		vec![key("a").to_vec(), key("b").to_vec(), key("d").to_vec()],
		"the range cursor advances in key order, so an unordered range drops or duplicates keys"
	);

	assert_eq!(body(&all[0].1), "flushing-a", "a staged key must still be reported after its flush is taken");
	assert_eq!(body(&all[1].1), "live-b", "the later write must replace the staged value for that key");
	assert_eq!(body(&all[2].1), "live-d");
	assert_eq!(
		buffer.lookup_state(OP_A, &key("c")),
		BufferedState::Tombstone,
		"a removed key leaves the range but must still report as a tombstone, because that lookup is what \
		 masks the row sqlite still holds for it"
	);

	let other = buffer.state_page(OP_B, Bound::Unbounded, Bound::Unbounded, usize::MAX).items;
	assert_eq!(other.len(), 1, "a range must stay inside its operator, otherwise operators read each other");
	assert_eq!(body(&other[0].1), "other-operator");

	let window = buffer.state_page(OP_A, Bound::Included(&key("b")), Bound::Excluded(&key("d")), usize::MAX).items;
	let window_keys: Vec<Vec<u8>> = window.iter().map(|(k, _)| k.as_slice().to_vec()).collect();
	assert_eq!(
		window_keys,
		vec![key("b").to_vec()],
		"the page must honour the bounds, otherwise it over-reads past its end"
	);

	let resumed = buffer.state_page(OP_A, Bound::Excluded(&key("a")), Bound::Included(&key("b")), usize::MAX).items;
	let resumed_keys: Vec<Vec<u8>> = resumed.iter().map(|(k, _)| k.as_slice().to_vec()).collect();
	assert_eq!(
		resumed_keys,
		vec![key("b").to_vec()],
		"an excluded lower bound is how the cursor resumes a page, so it must skip the seen key"
	);
}

#[test]
fn a_window_that_spans_nothing_reads_empty_instead_of_panicking() {
	let buffer = seeded_two_layer_buffer();

	for (label, start, end) in [
		("both bounds excluded on the same key", Bound::Excluded(key("b")), Bound::Excluded(key("b"))),
		("an excluded end on the included start", Bound::Included(key("b")), Bound::Excluded(key("b"))),
		("an excluded start under the included end", Bound::Excluded(key("b")), Bound::Included(key("b"))),
		("a start past its end", Bound::Included(key("d")), Bound::Included(key("b"))),
	] {
		let window = buffer.state_page(OP_A, start.as_ref(), end.as_ref(), usize::MAX).items;
		assert!(window.is_empty(), "{label} spans no key, so the range must report no rows");
	}
}

#[test]
fn a_window_closed_on_one_key_still_returns_that_key() {
	let buffer = seeded_two_layer_buffer();

	let window = buffer.state_page(OP_A, Bound::Included(&key("b")), Bound::Included(&key("b")), usize::MAX).items;
	let keys: Vec<Vec<u8>> = window.iter().map(|(k, _)| k.as_slice().to_vec()).collect();
	assert_eq!(keys, vec![key("b").to_vec()], "an inclusive pair on one key must still read that key");
	assert_eq!(body(&window[0].1), "live-b", "the overlay must still apply inside a one-key window");
}

#[test]
fn a_window_that_spans_nothing_still_reports_a_pending_drop() {
	let buffer = seeded_two_layer_buffer_with_dropped_operator();

	let window = buffer.state_page(OP_A, Bound::Excluded(&key("b")), Bound::Excluded(&key("b")), usize::MAX);
	assert!(window.items.is_empty(), "an empty span carries no rows");
	assert!(window.dropped, "a pending drop must be reported even when the span is empty");
}

fn seeded_two_layer_buffer() -> Resident {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("a"), row("flushing-a"));
	set(&buffer, OP_A, key("b"), row("flushing-b"));
	set(&buffer, OP_A, key("c"), row("flushing-c"));
	buffer.take_for_flush().expect("the seeded batch must be takeable");

	set(&buffer, OP_A, key("b"), row("live-b"));
	set(&buffer, OP_A, key("d"), row("live-d"));
	buffer
}

fn seeded_two_layer_buffer_with_dropped_operator() -> Resident {
	let buffer = Resident::new();
	buffer.record_drop(DropMarker::OperatorState(OP_A));
	set(&buffer, OP_A, key("a"), row("flushing-a"));
	set(&buffer, OP_A, key("b"), row("flushing-b"));
	set(&buffer, OP_A, key("c"), row("flushing-c"));
	buffer.take_for_flush().expect("the seeded batch must be takeable");

	set(&buffer, OP_A, key("b"), row("live-b"));
	set(&buffer, OP_A, key("d"), row("live-d"));
	buffer
}

#[test]
fn a_drop_clears_what_came_before_it_and_keeps_what_came_after() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("before"), row("v"));
	set(&buffer, OP_B, key("untouched"), row("v"));

	buffer.record_drop(DropMarker::OperatorState(OP_A));

	set(&buffer, OP_A, key("after"), row("v"));

	assert_eq!(
		buffer.lookup_state(OP_A, &key("before")),
		BufferedState::Dropped,
		"a write the drop erased must never be replayed into sqlite behind the drop"
	);
	assert!(
		matches!(buffer.lookup_state(OP_A, &key("after")), BufferedState::Row(_)),
		"a write recorded after the drop must survive it, otherwise a recreated operator loses state"
	);
	assert!(
		matches!(buffer.lookup_state(OP_B, &key("untouched")), BufferedState::Row(_)),
		"the drop is scoped to one operator"
	);

	let batch = buffer.take_for_flush().expect("the batch carries the marker and the later write");
	assert_eq!(
		batch.drops,
		vec![DropMarker::OperatorState(OP_A)],
		"the marker must reach the flusher; clearing memory alone leaves the sqlite rows behind"
	);
	assert_eq!(batch.writes.len(), 2, "only the post-drop write and the other operator's write remain");
}

#[test]
fn take_for_flush_on_an_empty_buffer_returns_none_and_leaves_flushing_clear() {
	let buffer = Resident::new();

	assert!(buffer.take_for_flush().is_none(), "an empty tick must not open a transaction");

	assert!(
		!flushing(&buffer),
		"a refused take must leave the flag clear, otherwise every later drop blocks forever on a \
		 flush that never runs"
	);
	assert!(!any_in_flight(&buffer), "nothing was taken, so there is no in-flight layer to read through");
}

#[test]
fn a_buffer_holding_only_a_drop_is_still_worth_flushing() {
	let buffer = Resident::new();
	buffer.record_drop(DropMarker::OperatorState(OP_A));

	let batch = buffer
		.take_for_flush()
		.expect("a drop with no writes must still flush; the rows it erases live in sqlite");
	assert_eq!(batch.drops, vec![DropMarker::OperatorState(OP_A)]);
}

#[test]
fn take_for_flush_sets_flushing_and_settle_flush_clears_it() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("k"), row("v"));
	let taken = buffer.take_for_flush().expect("the seeded batch must be takeable");

	assert!(flushing(&buffer), "a taken batch must mark the buffer flushing while it is on the device");
	assert!(any_in_flight(&buffer), "the taken batch stays readable while the flush runs");

	buffer.settle_flush(taken);

	assert!(!flushing(&buffer), "a completed flush must clear the flushing mark");
	assert!(!any_in_flight(&buffer), "the settled batch is durable, so nothing may still be staged for flush");
}

#[test]
fn apply_batch_maps_every_write_variant_onto_its_entry() {
	let buffer = Resident::new();
	buffer.apply_batch_with_checkpoints(
		&[
			OperatorWrite::Insert {
				operator: OP_A,
				key: GroupStateKey::bound_unchecked(key("set")),
				post: row("v"),
			},
			OperatorWrite::Remove {
				operator: OP_A,
				key: GroupStateKey::bound_unchecked(key("removed")),
			},
		],
		&[],
		&[],
		&[],
		Some(next_lsn()),
	);

	let BufferedState::Row(set) = buffer.lookup_state(OP_A, &key("set")) else {
		panic!("a Set must land in the state map")
	};
	assert_eq!(row_body(&set), "v");
	assert_eq!(
		buffer.lookup_state(OP_A, &key("removed")),
		BufferedState::Tombstone,
		"a Remove must land as a tombstone, not as a missing entry"
	);
}

#[test]
fn a_combined_apply_lands_the_state_and_the_checkpoints_in_one_taken_batch() {
	let buffer = Resident::new();

	buffer.apply_batch_with_checkpoints(
		&[OperatorWrite::Insert {
			operator: OP_A,
			key: GroupStateKey::bound_unchecked(key("state")),
			post: row("v"),
		}],
		&[(FlowId(3), checkpoint_at(12))],
		&[FlowId(4)],
		&[],
		None,
	);

	let batch = buffer.take_for_flush().expect("the combined apply must dirty the buffer");

	assert_eq!(
		staged_body(written(&batch, OP_A, &key("state")).expect("the state write must be in the batch")),
		"v",
		"the state of the committed slice must ride the same batch as its checkpoint"
	);
	assert_eq!(
		batch.checkpoints.get(&FlowId(3)).copied(),
		Some(Some(checkpoint_at(12))),
		"the checkpoint must be in the very batch that carries the state; landing it in a later one \
		 lets a crash leave the checkpoint ahead of the state, and the flow resumes past state it \
		 never wrote"
	);
	assert_eq!(
		batch.checkpoints.get(&FlowId(4)).copied(),
		Some(None),
		"a checkpoint delete travels with the same slice, otherwise a dropped flow keeps a durable \
		 version after its state is gone"
	);

	assert_eq!(
		buffer.dirty_entries(),
		0,
		"nothing may be left behind for a second batch; a follow-up batch is exactly the split this \
		 entry point exists to prevent"
	);
}

#[test]
fn a_combined_apply_with_nothing_to_record_leaves_the_buffer_untouched() {
	let buffer = Resident::new();

	buffer.apply_batch_with_checkpoints(&[], &[], &[], &[], None);

	assert!(
		buffer.take_for_flush().is_none(),
		"a slice that changed nothing must not dirty the buffer, otherwise every idle commit opens a \
		 sqlite transaction"
	);
}

#[test]
fn an_empty_write_batch_leaves_the_buffer_untouched() {
	let buffer = Resident::new();
	buffer.apply_batch_with_checkpoints(&[], &[], &[], &[], Some(next_lsn()));

	assert!(
		buffer.take_for_flush().is_none(),
		"an empty apply must not dirty the buffer, otherwise every idle tick opens a transaction"
	);
}

#[test]
fn a_flow_that_keeps_writing_while_its_state_is_staged_still_lands_its_checkpoint() {
	let buffer = Resident::new();
	write_in_flow(&buffer, FLOW_A, 10, &[insert(OP_A, "k1", "v1")]);
	let writer = buffer.clone();
	buffer.set_stage_interlock(Box::new(move || {
		writer.apply_batch_with_checkpoints(&[insert(OP_A, "k1", "v2")], &[], &[], &[], None)
	}));

	let first = buffer.take_for_flush().expect("the seeded buffer yields a slice");
	assert_eq!(
		first.checkpoints.get(&FLOW_A).copied(),
		Some(Some(checkpoint_at(10))),
		"every write at or below version 10 was staged, so the checkpoint must not wait for an idle flow"
	);
	assert_eq!(
		staged_body(written(&first, OP_A, &key("k1")).expect("the staged write must be in the batch")),
		"v1",
		"the slice carries the value that was staged, not the one written during staging"
	);
	buffer.settle_flush(first);

	let second = buffer.take_for_flush().expect("the late write makes a second slice");
	assert_eq!(
		staged_body(written(&second, OP_A, &key("k1")).expect("the late write must be in the next batch")),
		"v2",
		"the write that landed during staging must not be lost"
	);
}

#[test]
fn a_checkpoint_with_no_pending_state_is_written_without_waiting_for_a_drain() {
	let buffer = Resident::new();
	buffer.record_checkpoint_set(FLOW_A, checkpoint_at(77));

	let batch = buffer.take_for_flush().expect("a checkpoint alone is worth a transaction");
	assert!(batch.writes.is_empty(), "the flow wrote no state, so none may be invented for it");
	assert_eq!(
		batch.checkpoints.get(&FLOW_A).copied(),
		Some(Some(checkpoint_at(77))),
		"nothing is pending for this flow, so everything it claims is already durable"
	);
}

#[test]
fn an_operator_with_no_flow_drains_without_blocking_any_checkpoint() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("orphan"), row("v"));
	buffer.record_checkpoint_set(FLOW_A, checkpoint_at(5));

	let batch = buffer.take_for_flush().expect("the seeded buffer yields a slice");
	assert!(written(&batch, OP_A, &key("orphan")).is_some(), "untagged state must still be made durable");
	assert_eq!(
		batch.checkpoints.get(&FLOW_A).copied(),
		Some(Some(checkpoint_at(5))),
		"an operator with no flow claims no flow, so it must not hold one back"
	);
}

#[test]
fn a_buffer_far_past_the_budget_drains_in_one_swap_and_loses_nothing() {
	let entry = entry_bytes("k0", "v0");
	let buffer = Resident::with_budget(entry * 2);
	for index in 0..5u64 {
		write_in_flow(&buffer, FLOW_A, index + 1, &[insert(OP_A, &format!("k{index}"), &format!("v{index}"))]);
	}
	for index in 5..10u64 {
		write_in_flow(&buffer, FLOW_B, index + 1, &[insert(OP_B, &format!("k{index}"), &format!("v{index}"))]);
	}

	let batch = buffer.take_for_flush().expect("the seeded buffer yields a batch");
	assert_eq!(operators_of(&batch), vec![OP_A, OP_B], "one swap must carry every flow past any budget");
	assert_eq!(
		buffer.dirty_entries(),
		0,
		"a row left behind by the swap is committed state with no way to the device"
	);
	let mut seen: Vec<Vec<u8>> = batch.writes.iter().map(|(_, taken, _)| taken.as_slice().to_vec()).collect();
	buffer.settle_flush(batch);

	assert!(buffer.take_for_flush().is_none(), "the drain must terminate once everything has been handed out");
	let total = seen.len();
	seen.sort();
	seen.dedup();
	assert_eq!(seen.len(), total, "a key handed out twice is a key written twice");
	assert_eq!(total, 10, "every buffered key must reach the batch exactly once");
}

#[test]
fn a_key_rewritten_during_its_flush_flushes_as_the_later_value() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("k1"), row("early"));

	let first = buffer.take_for_flush().expect("the seeded buffer yields a first slice");
	assert_eq!(written(&first, OP_A, &key("k1")).map(staged_body), Some("early".to_string()));

	set(&buffer, OP_A, key("k1"), row("late"));
	let BufferedState::Row(found) = buffer.lookup_state(OP_A, &key("k1")) else {
		panic!("the rewritten key must read from the live layer")
	};
	assert_eq!(
		row_body(&found),
		"late",
		"the in-flight slice still holds the earlier value, so a read that prefers it serves state the \
		 operator has already replaced"
	);
	buffer.settle_flush(first);

	let second = buffer.take_for_flush().expect("the rewrite recorded during the flush makes a second slice");
	assert_eq!(
		written(&second, OP_A, &key("k1")).map(staged_body),
		Some("late".to_string()),
		"the later slice must carry the later value; carrying the earlier one would overwrite the rewrite \
		 in sqlite and silently roll the key back"
	);
	buffer.settle_flush(second);
	assert!(buffer.take_for_flush().is_none(), "the drain must terminate once everything has been handed out");
}

#[test]
fn a_key_rewritten_while_its_flush_is_in_flight_is_read_once() {
	let buffer = Resident::new();
	let k = state_key("a");
	set(&buffer, OP_A, k.clone(), row("v1"));
	buffer.take_for_flush().expect("the seeded batch must be takeable");
	set(&buffer, OP_A, k.clone(), row("rewritten"));

	assert_eq!(
		live_rows(&buffer, OP_A),
		vec![(k, "rewritten".to_string())],
		"the key must be read once, holding the rewrite, however many batches hold a copy of it"
	);
}

#[test]
fn a_key_removed_while_its_flush_is_in_flight_is_not_read_at_all() {
	let buffer = Resident::new();
	let k = state_key("a");
	set(&buffer, OP_A, k.clone(), row("v1"));
	buffer.take_for_flush().expect("the seeded batch must be takeable");
	remove(&buffer, OP_A, k.clone());

	assert_eq!(
		live_rows(&buffer, OP_A),
		Vec::new(),
		"a key the newest batch tombstones is gone, so the in-flight value must never be read"
	);
}

#[test]
fn a_rewritten_key_charges_its_key_once_and_only_the_row_that_stands() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("k1"), row("aaaaaaaa"));
	assert_eq!(resident_bytes(&buffer), entry_bytes("k1", "aaaaaaaa"), "a first write charges its key and its row");

	set(&buffer, OP_A, key("k1"), row("bb"));

	assert_eq!(
		resident_bytes(&buffer),
		entry_bytes("k1", "bb"),
		"the collapse must drop the outgoing row and charge the key exactly once, otherwise every rewrite \
		 of a hot key counts twice"
	);
}

#[test]
fn a_tombstone_keeps_its_key_charged() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("k1"), row("value"));

	remove(&buffer, OP_A, key("k1"));

	assert_eq!(
		resident_bytes(&buffer),
		entry_bytes("k1", ""),
		"a tombstone still holds its key in memory; charging it zero hides a keyspace that is all deletes"
	);
	assert_eq!(
		buffer.lookup_state(OP_A, &key("k1")),
		BufferedState::Tombstone,
		"the charge must come from a slot that is really still there"
	);
}

#[test]
fn a_tombstone_recorded_first_charges_its_key() {
	let buffer = Resident::new();

	remove(&buffer, OP_A, key("k1"));

	assert_eq!(
		resident_bytes(&buffer),
		entry_bytes("k1", ""),
		"a delete-only key is resident too; a free tombstone lets a delete storm escape the budget"
	);
}

#[test]
fn a_swap_moves_exactly_the_dirty_bytes_into_the_batch() {
	let buffer = Resident::with_budget(entry_bytes("k1", "aaa"));
	write_in_flow(&buffer, FLOW_A, 1, &[insert(OP_A, "k1", "aaa")]);
	write_in_flow(&buffer, FLOW_B, 2, &[insert(OP_B, "k2", "bbbbb")]);
	let before = resident_bytes(&buffer);

	let taken = buffer.take_for_flush().expect("the seeded buffer yields a batch");

	assert_eq!(
		taken.bytes,
		entry_bytes("k1", "aaa").saturating_add(entry_bytes("k2", "bbbbb")),
		"the batch must carry exactly the bytes that were dirty, or the flush budget drifts"
	);
	assert_eq!(
		resident_bytes(&buffer),
		before,
		"a frozen row stays resident for reads, so the swap must not release it from memory"
	);
	assert_eq!(dirty_entries_of(&buffer, OP_A), 0, "the first flow has nothing left needing a write");
	assert_eq!(dirty_entries_of(&buffer, OP_B), 0, "the second flow has nothing left needing a write");
	assert_eq!(
		buffer.shared().dirty_footprint(),
		ByteSize::ZERO,
		"a swap that keeps the charge never lets the budget recover"
	);
}

#[test]
fn a_split_that_takes_everything_leaves_nothing_dirty() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("k1"), row("aaa"));
	let before = resident_bytes(&buffer);

	let taken = buffer.take_for_flush().expect("the seeded buffer yields a slice");

	assert_eq!(taken.bytes, before, "a slice that took everything carries the whole charge");
	assert_eq!(
		buffer.dirty_entries(),
		0,
		"a residue left unstaged never drains, so the buffer flushes on every commit forever"
	);
	assert_eq!(
		resident_bytes(&buffer),
		before,
		"taking everything stages the entries in place, so they stay resident for reads"
	);
}

#[test]
fn a_drop_marker_releases_the_bytes_of_everything_it_clears() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("k1"), row("gone"));
	set(&buffer, OP_B, key("k2"), row("stays"));

	buffer.record_drop(DropMarker::OperatorState(OP_A));

	assert_eq!(
		resident_bytes(&buffer),
		entry_bytes("k2", "stays"),
		"only the surviving operator may still be charged; a dropped operator's bytes are gone from RAM"
	);
}

#[test]
fn a_selected_slice_stays_resident_across_the_settle() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("k1"), row("value"));
	let charged = resident_bytes(&buffer);

	let batch = buffer.take_for_flush().expect("the seeded buffer yields a slice");

	assert_eq!(batch.bytes, charged, "the slice carries the charge it took");
	assert_eq!(
		resident_bytes(&buffer),
		charged,
		"the in-flight slice is still held in memory, so the buffer must keep counting it"
	);

	buffer.settle_flush(batch);

	assert_eq!(
		resident_bytes(&buffer),
		charged,
		"the settle makes the rows durable without evicting them; only the evictor gives memory back"
	);
	assert_eq!(buffer.dirty_entries(), 0, "a settled entry matches sqlite and must not be rewritten");
}

#[test]
fn a_full_mutation_sequence_leaves_only_the_untouched_operators_rows() {
	let buffer = Resident::new();
	let first = state_key("k1");
	let second = state_key("k2");
	let flushed = state_key("k4");
	let neighbour = state_key("k5");

	set(&buffer, OP_A, first.clone(), row("v1"));

	set(&buffer, OP_A, second.clone(), row("v2"));
	set(&buffer, OP_A, flushed.clone(), row("v4"));

	set(&buffer, OP_A, first.clone(), row("v1-longer"));

	let taken = buffer.take_for_flush().expect("the seeded batch must be takeable");

	set(&buffer, OP_A, first.clone(), row("v1-live"));

	remove(&buffer, OP_A, second.clone());

	buffer.settle_flush(taken);

	set(&buffer, OP_B, neighbour.clone(), row("v5"));

	buffer.record_drop(DropMarker::OperatorState(OP_A));

	assert_eq!(live_rows(&buffer, OP_A), Vec::new(), "no row of the dropped operator may survive the drop");
	assert_eq!(
		live_rows(&buffer, OP_B),
		vec![(neighbour, "v5".to_string())],
		"the untouched operator must keep its row"
	);
}

#[test]
fn a_live_row_shadows_its_in_flight_twin_across_keyspaces() {
	let buffer = Resident::new();
	let mut flight = Vec::new();
	for group in [7u128, 9] {
		for name in ["a", "b"] {
			flight.push(key_in(group, name));
			flight.push(right_key_in(group, name));
		}
	}
	for key in &flight {
		set(&buffer, OP_A, key.clone(), row("flight"));
	}
	buffer.take_for_flush().expect("the seeded batch must be takeable");

	let shadowed = [key_in(7, "a"), right_key_in(9, "b")];
	let added = right_key_in(7, "c");
	for key in shadowed.iter().chain([&added]) {
		set(&buffer, OP_A, key.clone(), row("live"));
	}

	let mut expected = flight.clone();
	expected.push(added.clone());
	expected.sort();

	let seen = buffer.state_page(OP_A, Bound::Unbounded, Bound::Unbounded, usize::MAX).items;
	assert_eq!(
		seen.iter().map(|(key, _)| key.as_slice().to_vec()).collect::<Vec<_>>(),
		expected.iter().map(|key| key.to_vec()).collect::<Vec<_>>(),
		"a key must appear exactly once, in encoded order, however many keyspaces the operator spans"
	);

	for ((_, found), key) in seen.iter().zip(expected.iter()) {
		let want = if shadowed.contains(key) || key == &added {
			"live"
		} else {
			"flight"
		};
		assert_eq!(body(found), want, "the live layer must win for every key it shadows");
	}
}

#[test]
fn a_last_page_is_the_exact_reverse_tail_of_a_forward_page() {
	let buffer = Resident::new();
	let mut seeded = Vec::new();
	for group in [7u128, 9] {
		for name in ["a", "b"] {
			seeded.push(key_in(group, name));
			seeded.push(right_key_in(group, name));
		}
	}
	for key in &seeded {
		set(&buffer, OP_A, key.clone(), row("flight"));
	}
	buffer.take_for_flush().expect("the seeded batch must be takeable");
	set(&buffer, OP_A, seeded[0].clone(), row("live"));
	remove(&buffer, OP_A, seeded[5].clone());

	let mut expected: Vec<_> = seeded.iter().filter(|key| *key != &seeded[5]).cloned().collect();
	expected.sort();

	let forward = buffer.state_page(OP_A, Bound::Unbounded, Bound::Unbounded, seeded.len()).items;
	assert_eq!(
		forward.iter().map(|(key, _)| key.as_slice().to_vec()).collect::<Vec<_>>(),
		expected.iter().map(|key| key.to_vec()).collect::<Vec<_>>(),
		"the forward page must serve every key once in encoded order before the reverse can mirror it"
	);

	for limit in 1..=forward.len() {
		let back = buffer.state_last_page(OP_A, Bound::Unbounded, Bound::Unbounded, limit).items;
		let mut tail = forward[forward.len() - limit..].to_vec();
		tail.reverse();
		assert_eq!(
			back.iter()
				.map(|(key, value)| (key.as_slice().to_vec(), value.as_ref().map(row_body)))
				.collect::<Vec<_>>(),
			tail.iter()
				.map(|(key, value)| (key.as_slice().to_vec(), value.as_ref().map(row_body)))
				.collect::<Vec<_>>(),
			"a page taken from the back must mirror the tail of the forward page, values included"
		);
	}
}

#[test]
fn an_idle_flush_over_a_populated_device_never_touches_the_device() {
	let device = TestingPersistent::new(Arc::new(NoFaults));
	let buffer = Resident::new();
	buffer.attach_sinks(PersistentTier::Testing(device.clone()), OperatorRangeTier::Absent, None);

	set(&buffer, OP_A, key("k"), row("v"));
	buffer.flush_all();
	let settled = device.calls();
	assert!(settled > 0, "the first flush must reach the device, otherwise the idle flushes below prove nothing");

	for _ in 0..3 {
		buffer.flush_all();
	}
	assert_eq!(
		device.calls(),
		settled,
		"a flush with nothing staged must not call the device; a census per slice scans every row on disk \
		 and holds the commit lock for as long as the scan runs"
	);
}

#[test]
fn a_flush_under_a_zero_budget_still_carries_every_staged_row() {
	let buffer = Resident::with_budget(ByteSize::ZERO);
	buffer.attach_sinks(
		PersistentTier::Testing(TestingPersistent::new(Arc::new(NoFaults))),
		OperatorRangeTier::Absent,
		None,
	);
	set(&buffer, OP_A, key("a"), row("1"));
	set(&buffer, OP_B, key("b"), row("2"));
	buffer.flush_all();

	assert!(
		!buffer.pending(),
		"a zero budget took nothing, so the flush returned with every row still unpersisted"
	);
	assert_eq!(buffer.metrics().persisted, 2, "the flush must carry both staged rows down");
}

#[derive(Debug, Clone, PartialEq)]
enum RangeCall {
	Insert(OperatorId, EncodedKey),
	Retract(OperatorId, Vec<EncodedKey>),
}

#[derive(Default)]
struct RecordingRange {
	calls: Mutex<Vec<RangeCall>>,
}

impl RangeSink for RecordingRange {
	fn lookup(&self, _operator: OperatorId, _key: &EncodedKey) -> Option<Option<EncodedPodRow>> {
		None
	}

	fn insert(&self, operator: OperatorId, key: &EncodedKey, _row: EncodedPodRow) {
		self.calls.lock().push(RangeCall::Insert(operator, key.clone()));
	}

	fn retract_run(&self, operator: OperatorId, keys: &[&EncodedKey]) {
		self.calls.lock().push(RangeCall::Retract(operator, keys.iter().map(|key| (*key).clone()).collect()));
	}

	fn invalidate_group(&self, _operator: OperatorId, _group: GroupId, _occupied: KeyspaceMask) {}

	fn invalidate_operator(&self, _operator: OperatorId) {}

	fn keyspace_metrics(&self) -> Vec<RangeKeyspaceMetrics> {
		Vec::new()
	}
}

#[test]
fn a_flush_hands_the_range_tier_each_unbroken_run_of_removals_in_batch_order() {
	let group = GroupId::hashed(Hash128(7));
	let staged = |name: &str| GroupStateKey::new(group, KeyspaceId::JOIN_ROW_FORGET, name.as_bytes());
	let batch = FlushBatch {
		writes: vec![
			(OP_A, staged("a1"), StagedWrite::Set(row("v"))),
			(OP_A, staged("a2"), StagedWrite::Remove),
			(OP_A, staged("a3"), StagedWrite::Remove),
			(OP_A, staged("a4"), StagedWrite::Set(row("v"))),
			(OP_A, staged("a5"), StagedWrite::Remove),
			(OP_B, staged("b1"), StagedWrite::Remove),
			(OP_A, staged("a6"), StagedWrite::Remove),
		],
		..FlushBatch::default()
	};
	let range = RecordingRange::default();

	invalidate_flushed(&range, &batch);

	let encoded = |name: &str| staged(name).as_encoded().clone();
	assert_eq!(
		*range.calls.lock(),
		vec![
			RangeCall::Insert(OP_A, encoded("a1")),
			RangeCall::Retract(OP_A, vec![encoded("a2"), encoded("a3")]),
			RangeCall::Insert(OP_A, encoded("a4")),
			RangeCall::Retract(OP_A, vec![encoded("a5")]),
			RangeCall::Retract(OP_B, vec![encoded("b1")]),
			RangeCall::Retract(OP_A, vec![encoded("a6")]),
		],
		"removals must reach the range tier as unbroken runs, in the order the batch staged them"
	);
}

struct RefuseApply;

impl PersistentHooks for RefuseApply {
	fn on_apply(&self, _batch: &FlushBatch) -> ApplyOutcome {
		ApplyOutcome::Err(StoreOperatorError::Backend {
			message: "apply refused".to_string(),
		})
	}
}

#[test]
#[should_panic(expected = "a dropped batch loses buffered rows")]
fn a_refused_flush_stops_the_store_instead_of_settling_rows_it_never_wrote() {
	let buffer = Resident::new();
	buffer.attach_sinks(
		PersistentTier::Testing(TestingPersistent::new(Arc::new(RefuseApply))),
		OperatorRangeTier::Absent,
		None,
	);

	set(&buffer, OP_A, key("k"), row("v"));
	buffer.flush_all();
}

fn evict_fixture() -> Resident {
	let buffer = Resident::with_limits(ResidentLimits {
		budget: entry_bytes("", "row") * 4,
		..ResidentLimits::default()
	});
	buffer.attach_evictor(Waker::Silent);
	buffer
}

fn fill(buffer: &Resident, rows: Range<u32>) {
	for index in rows {
		set(buffer, OP_A, key(&format!("k{index}")), row("row"));
	}
}

fn drain(buffer: &Resident) {
	while let Some(taken) = buffer.take_for_flush() {
		buffer.settle_flush(taken);
	}
}

#[test]
fn a_burst_of_over_budget_commits_sends_one_evict_wake_until_the_evictor_runs() {
	let buffer = evict_fixture();
	fill(&buffer, 0..16);
	assert!(resident_bytes(&buffer) > buffer.budget(), "the burst must push the buffer over its budget");
	assert_eq!(buffer.metrics().evict_wakes, 1, "a burst of over-budget commits queued more than one evict wake");

	drain(&buffer);
	assert_eq!(buffer.metrics().evict_wakes, 1, "a settle re-sent a wake the evictor had not picked up yet");

	let (evicted, _) = buffer.evict_to_capacity();
	assert!(evicted > 0, "the settled rows are clean, so the sweep must free some of them");
	assert!(resident_bytes(&buffer) <= buffer.budget(), "the sweep must bring the buffer back under budget");

	fill(&buffer, 16..32);
	assert_eq!(
		buffer.metrics().evict_wakes,
		2,
		"once the evictor has run, the next over-budget commit must wake it again"
	);
}

#[test]
fn a_sweep_that_cannot_reach_the_budget_parks_the_evictor_until_a_flush_settles() {
	let buffer = evict_fixture();
	fill(&buffer, 0..16);
	assert_eq!(buffer.metrics().evict_wakes, 1, "the first over-budget commit must wake the evictor");

	let (evicted, _) = buffer.evict_to_capacity();
	assert_eq!(evicted, 0, "an unflushed buffer holds nothing clean to evict");

	fill(&buffer, 16..32);
	assert_eq!(
		buffer.metrics().evict_wakes,
		1,
		"commits after a sweep that could not reach the budget woke the evictor before a flush made anything clean"
	);

	drain(&buffer);
	assert_eq!(
		buffer.metrics().evict_wakes,
		2,
		"the settle that made rows clean must wake the parked evictor exactly once"
	);

	let (evicted, _) = buffer.evict_to_capacity();
	assert!(evicted > 0, "the woken sweep must free the rows the flush made clean");
}

#[test]
fn a_sweep_that_reaches_the_budget_does_not_park_the_evictor() {
	let buffer = evict_fixture();
	fill(&buffer, 0..16);
	drain(&buffer);
	fill(&buffer, 16..19);

	buffer.evict_to_capacity();
	assert!(resident_bytes(&buffer) <= buffer.budget(), "the clean rows must be enough to reach the budget");
	assert!(
		dirty_entries_of(&buffer, OP_A) > 0,
		"the dirty rows must survive the sweep, or this test proves nothing"
	);

	fill(&buffer, 19..40);
	assert_eq!(
		buffer.metrics().evict_wakes,
		2,
		"an over-budget commit after a sweep that reached the budget must wake the evictor without waiting for a flush"
	);
}

#[test]
fn a_settle_during_a_parked_sweep_queues_exactly_one_wake() {
	let buffer = evict_fixture();
	fill(&buffer, 0..16);
	buffer.evict_to_capacity();

	drain(&buffer);
	assert_eq!(buffer.metrics().evict_wakes, 2, "the settle must queue exactly one wake for the parked evictor");

	buffer.shared().evict_parked.store(true, Ordering::Release);
	let (evicted, _) = buffer.evict_to_capacity();
	assert!(evicted > 0, "the queued sweep must free the rows the settle made clean");
	assert!(resident_bytes(&buffer) <= buffer.budget(), "the queued sweep must bring the buffer back under budget");

	fill(&buffer, 16..32);
	assert_eq!(
		buffer.metrics().evict_wakes,
		3,
		"the queued sweep reached the budget, so it must clear the stale park and let the next commit wake it"
	);
}

#[test]
fn a_miss_after_a_drop_has_settled_never_waits_on_the_global_lock() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("before"), row("v"));
	buffer.record_drop(DropMarker::OperatorState(OP_A));
	set(&buffer, OP_B, key("neighbour"), row("v"));
	let taken = buffer.take_for_flush().expect("the drop and the neighbour's write make a batch");
	buffer.settle_flush(taken);

	let held = buffer.shared().global.lock();
	let (sent, received) = mpsc::channel();
	let reader = buffer.clone();
	let lookup = thread::spawn(move || {
		sent.send(reader.lookup_state(OP_A, &key("missing"))).expect("the test is still waiting");
	});
	let answer = received.recv_timeout(Duration::from_seconds_const(5).to_std());
	drop(held);
	lookup.join().expect("the lookup thread must finish once the lock is released");

	assert_eq!(answer, Ok(BufferedState::Absent), "a miss on a settled drop blocked on the global lock");
}

fn checkpoint_at(version: u64) -> FlowCheckpoint {
	FlowCheckpoint {
		version: CommitVersion(version),
		lsn: Lsn::new(version + 1_000),
	}
}

#[test]
fn a_drop_waits_for_staging_so_a_slice_never_carries_it_with_the_rows_it_clears() {
	let buffer = Resident::new();
	set(&buffer, OP_A, key("before"), row("v"));

	let staging = buffer.flush_guard();
	let (sent, received) = mpsc::channel();
	let dropper = buffer.clone();
	let dropping = thread::spawn(move || {
		dropper.record_drop(DropMarker::OperatorState(OP_A));
		sent.send(()).expect("the test is still waiting");
	});
	let finished_during_staging = received.recv_timeout(StdDuration::from_millis(200)).is_ok();
	let first = buffer.take_for_flush().expect("the write makes a slice");
	drop(staging);
	dropping.join().expect("the drop must finish once staging ends");

	assert!(!finished_during_staging, "a drop ran while staging held the buffer, so it can split a slice");
	assert!(first.drops.is_empty(), "the drop landed in the slice that still carries the rows it clears");
	assert!(written(&first, OP_A, &key("before")).is_some(), "the row written before the drop must be staged");
	buffer.settle_flush(first);

	let second = buffer.take_for_flush().expect("the drop makes the next slice");
	assert_eq!(second.drops.len(), 1, "the drop must reach the disk after the rows it clears");
	assert!(
		written(&second, OP_A, &key("before")).is_none(),
		"a row cleared by the drop must not be written again"
	);
}

#[test]
fn a_swap_carries_each_checkpoint_with_the_rows_that_earn_it() {
	let buffer = Resident::new();
	write_in_flow(&buffer, FLOW_A, 10, &[insert(OP_A, "k1", "v1")]);
	write_in_flow(&buffer, FLOW_B, 20, &[insert(OP_B, "k2", "v2")]);

	let first = buffer.take_for_flush().expect("the seeded buffer yields a batch");
	assert_eq!(first.checkpoints.get(&FLOW_A).copied(), Some(Some(checkpoint_at(10))));
	assert_eq!(first.checkpoints.get(&FLOW_B).copied(), Some(Some(checkpoint_at(20))));
	assert!(written(&first, OP_A, &key("k1")).is_some());
	assert!(written(&first, OP_B, &key("k2")).is_some());

	write_in_flow(&buffer, FLOW_A, 30, &[insert(OP_A, "k3", "v3")]);
	assert_eq!(
		buffer.lookup_checkpoint(FLOW_A),
		Some(Some(checkpoint_at(30))),
		"a read must see the newest checkpoint while an older one is on its way to the device"
	);
	assert!(written(&first, OP_A, &key("k3")).is_none(), "a write after the swap must not join the frozen batch");
	assert_eq!(
		first.checkpoints.get(&FLOW_A).copied(),
		Some(Some(checkpoint_at(10))),
		"a checkpoint recorded after the swap must not join the frozen batch"
	);
	buffer.settle_flush(first);

	let second = buffer.take_for_flush().expect("the write after the swap makes the next batch");
	assert_eq!(second.checkpoints.get(&FLOW_A).copied(), Some(Some(checkpoint_at(30))));
	assert!(written(&second, OP_A, &key("k3")).is_some());
	assert!(!second.checkpoints.contains_key(&FLOW_B), "a settled checkpoint must not be written again");
}

#[test]
fn a_periodic_flush_swaps_once_and_leaves_later_writes_for_the_next_one() {
	let buffer = Resident::new();
	buffer.attach_sinks(
		PersistentTier::Testing(TestingPersistent::new(Arc::new(NoFaults))),
		OperatorRangeTier::Absent,
		None,
	);
	set(&buffer, OP_A, key("before"), row("1"));
	let writer = buffer.clone();
	buffer.set_persist_interlock(Box::new(move || set(&writer, OP_A, key("during"), row("2"))));

	buffer.flush_once();

	assert_eq!(buffer.metrics().persisted, 1, "one periodic flush must write only what its swap froze");
	assert_eq!(buffer.dirty_entries(), 1, "a write made during the flush must wait for the next swap");

	buffer.flush_once();
	assert_eq!(buffer.metrics().persisted, 2, "the next periodic flush must carry the later write");
	assert!(!buffer.pending());
}

#[test]
fn a_full_flush_keeps_swapping_until_nothing_is_left() {
	let buffer = Resident::new();
	buffer.attach_sinks(
		PersistentTier::Testing(TestingPersistent::new(Arc::new(NoFaults))),
		OperatorRangeTier::Absent,
		None,
	);
	set(&buffer, OP_A, key("before"), row("1"));
	let writer = buffer.clone();
	buffer.set_persist_interlock(Box::new(move || set(&writer, OP_A, key("during"), row("2"))));

	buffer.flush_all();

	assert_eq!(buffer.metrics().persisted, 2, "a full flush must also carry the write made during its first swap");
	assert!(!buffer.pending());
}

#[test]
fn a_remove_during_the_swap_is_never_lost_to_the_filter_gap() {
	let buffer = Resident::new();
	buffer.attach_sinks(
		PersistentTier::Testing(TestingPersistent::new(Arc::new(NoFaults))),
		OperatorRangeTier::Absent,
		None,
	);
	set(&buffer, OP_A, key("k"), row("v"));
	let writer = buffer.clone();
	buffer.set_stage_interlock(Box::new(move || remove(&writer, OP_A, key("k"))));

	let first = buffer.take_for_flush().expect("the write makes a batch");
	assert!(written(&first, OP_A, &key("k")).is_some(), "the frozen row may reach the device");
	assert!(
		matches!(buffer.lookup_state(OP_A, &key("k")), BufferedState::Tombstone),
		"a read after the remove must not find the row it removed"
	);
	buffer.settle_flush(first);

	let second = buffer.take_for_flush().expect("the remove makes the next batch");
	assert!(
		matches!(written(&second, OP_A, &key("k")), Some(StagedWrite::Remove)),
		"the device holds the frozen row, so only a delete can clear it"
	);
}

fn forget(buffer: &Resident, operator: OperatorId, group: u128) {
	forget_batch(buffer, operator, &[group]);
}

fn flushing_buffer() -> Resident {
	let buffer = Resident::new();
	buffer.attach_sinks(
		PersistentTier::Testing(TestingPersistent::new(Arc::new(NoFaults))),
		OperatorRangeTier::Absent,
		None,
	);
	buffer
}

#[test]
fn a_forgotten_group_leaves_no_row_no_marker_and_no_byte_in_memory() {
	let survivor_only = flushing_buffer();
	set(&survivor_only, OP_A, key_in(9, "s"), row("keep"));
	survivor_only.flush_once();

	let buffer = flushing_buffer();
	set(&buffer, OP_A, key_in(9, "s"), row("keep"));
	set(&buffer, OP_A, key_in(7, "a"), row("gone"));
	set(&buffer, OP_A, right_key_in(7, "b"), row("gone"));
	buffer.flush_once();

	forget(&buffer, OP_A, 7);
	buffer.flush_once();

	assert!(!matches!(buffer.lookup_state(OP_A, &key_in(7, "a")), BufferedState::Row(_)), "the left row must go");
	assert!(
		!matches!(buffer.lookup_state(OP_A, &right_key_in(7, "b")), BufferedState::Row(_)),
		"every keyspace of the group must go, not just the first"
	);
	assert!(matches!(buffer.lookup_state(OP_A, &key_in(9, "s")), BufferedState::Row(_)), "a neighbour must stay");
	assert_eq!(resident_bytes(&buffer), resident_bytes(&survivor_only), "every forgotten byte must be released");
}

#[test]
fn a_forget_pass_leaves_the_same_group_of_another_operator_alone() {
	let buffer = flushing_buffer();
	set(&buffer, OP_A, key_in(7, "a"), row("gone"));
	set(&buffer, OP_B, key_in(7, "a"), row("keep"));
	buffer.flush_once();

	forget(&buffer, OP_A, 7);
	buffer.flush_once();

	assert!(!matches!(buffer.lookup_state(OP_A, &key_in(7, "a")), BufferedState::Row(_)));
	assert!(matches!(buffer.lookup_state(OP_B, &key_in(7, "a")), BufferedState::Row(_)));
}

#[test]
fn a_row_written_during_the_forgetting_flush_stays_readable_and_reaches_the_next_flush() {
	let buffer = flushing_buffer();
	set(&buffer, OP_A, key_in(7, "a"), row("old"));
	buffer.flush_once();

	forget(&buffer, OP_A, 7);
	let writer = buffer.clone();
	buffer.set_persist_interlock(Box::new(move || set(&writer, OP_A, key_in(7, "late"), row("new"))));
	buffer.flush_once();

	assert!(
		matches!(buffer.lookup_state(OP_A, &key_in(7, "late")), BufferedState::Row(_)),
		"a dirty row must survive the forget pass"
	);
	assert_eq!(buffer.dirty_entries(), 1, "the dirty row still has to be written");
}

#[test]
fn a_crash_before_the_flush_keeps_the_index_row_and_the_group_on_the_device() {
	let device = TestingPersistent::new(Arc::new(NoFaults));
	let buffer = Resident::new();
	buffer.attach_sinks(PersistentTier::Testing(device.clone()), OperatorRangeTier::Absent, None);
	let index = typed_key::<JoinLeft>(GroupId::ROOT, &Asc(row_number_of("idx"))).into_encoded();
	set(&buffer, OP_A, index.clone(), row("due"));
	set(&buffer, OP_A, key_in(7, "a"), row("data"));
	buffer.flush_once();

	remove(&buffer, OP_A, index.clone());
	forget(&buffer, OP_A, 7);
	drop(buffer);

	let stored = |key: &EncodedKey| {
		let key = GroupStateKey::from_framed(key.clone()).expect("test keys are framed operator state keys");
		device.get(OP_A, &[key]).unwrap().pop().flatten().is_some()
	};
	assert!(stored(&index), "the index row must still be due after a restart");
	assert!(stored(&key_in(7, "a")), "the group must still be there for the index row to close again");
}

fn measured_row_bytes() -> u64 {
	let buffer = Resident::new();
	fill(&buffer, 1000..1100);
	footprint_of(&buffer, OP_A) / 100
}

fn local_cap_fixture() -> Resident {
	let buffer = Resident::with_limits(ResidentLimits {
		budget: ByteSize::from_bytes(measured_row_bytes() * 256),
		..ResidentLimits::default()
	});
	buffer.attach_evictor(Waker::Silent);
	set(&buffer, OP_B, key("quiet"), row("row"));
	buffer
}

fn footprint_of(buffer: &Resident, operator: OperatorId) -> u64 {
	buffer.shared().slot(operator).map_or(0, |slot| slot.inner.lock().buckets.footprint().as_bytes())
}

fn entries_of(buffer: &Resident, operator: OperatorId) -> usize {
	buffer.shared().slot(operator).map_or(0, |slot| slot.inner.lock().buckets.entry_count())
}

fn local_cap(buffer: &Resident) -> u64 {
	buffer.shared().local_caps(buffer.shared().slots.len() as u64).0.as_bytes()
}

fn flush_rounds(buffer: &Resident, rounds: u32) {
	for round in 0..rounds {
		set(buffer, OP_A, key(&format!("round{round}")), row("row"));
		drain(buffer);
	}
}

#[test]
fn a_sweep_over_a_local_cap_frees_down_to_the_low_water_mark() {
	let buffer = local_cap_fixture();
	fill(&buffer, 0..150);
	drain(&buffer);
	assert!(footprint_of(&buffer, OP_A) > local_cap(&buffer), "the fixture must put the operator over its cap");

	buffer.evict_to_capacity();

	let low_water = local_cap(&buffer) / 100 * LOCAL_LOW_WATER_PERCENT;
	assert!(footprint_of(&buffer, OP_A) <= low_water, "the sweep stopped above the low water mark");
	assert!(entries_of(&buffer, OP_A) > 0, "the low water mark must not empty the operator");
}

#[test]
fn a_write_just_after_a_low_water_sweep_does_not_wake_the_evictor() {
	let buffer = local_cap_fixture();
	fill(&buffer, 0..150);
	drain(&buffer);
	buffer.evict_to_capacity();
	let wakes = buffer.metrics().evict_wakes;

	fill(&buffer, 1000..1002);

	assert_eq!(buffer.metrics().evict_wakes, wakes, "the room below the cap must absorb the next writes");
}

#[test]
fn a_sweep_for_one_operator_leaves_the_others_alone() {
	let buffer = local_cap_fixture();
	drain(&buffer);
	fill(&buffer, 0..150);
	drain(&buffer);
	let quiet = entries_of(&buffer, OP_B);
	let quiet_flushes = buffer.shared().slot(OP_B).expect("slot").inner.lock().flushes_since_swept;

	for _ in 0..50 {
		buffer.evict_to_capacity();
	}

	assert_eq!(entries_of(&buffer, OP_B), quiet, "a quiet operator under its cap lost rows");
	assert_eq!(
		buffer.shared().slot(OP_B).expect("slot").inner.lock().flushes_since_swept,
		quiet_flushes,
		"sweeps must not advance another operator's schedule, or sweep rate would drive emptying"
	);
}

#[test]
fn a_system_with_no_pressure_is_never_swept_however_many_flushes_pass() {
	let buffer = local_cap_fixture();
	drain(&buffer);
	flush_rounds(&buffer, STARVATION_FLUSHES * 3);
	let (evicted, _) = buffer.evict_to_capacity();
	assert_eq!(evicted, 0, "nothing is over any limit, so nothing may leave memory");
	assert_eq!(entries_of(&buffer, OP_B), 1, "a quiet operator lost its row with no pressure anywhere");
}

#[test]
fn a_quiet_operator_is_emptied_by_a_pressure_sweep_once_enough_flushes_have_passed() {
	let buffer = local_cap_fixture();
	drain(&buffer);
	flush_rounds(&buffer, STARVATION_FLUSHES - 3);
	fill(&buffer, 0..150);
	drain(&buffer);
	buffer.evict_to_capacity();
	assert_eq!(entries_of(&buffer, OP_B), 1, "swept before its flush count was reached");
	assert!(
		buffer.shared().slot(OP_B).expect("slot").inner.lock().flushes_since_swept > 0,
		"a sweep for another operator must not restart this one's schedule"
	);

	flush_rounds(&buffer, STARVATION_FLUSHES);
	fill(&buffer, 200..350);
	drain(&buffer);
	buffer.evict_to_capacity();
	assert_eq!(entries_of(&buffer, OP_B), 1, "the first starved pass only spends the row's second chance");
	assert_eq!(
		buffer.shared().slot(OP_B).expect("slot").inner.lock().flushes_since_swept,
		0,
		"a starved pass must restart the schedule"
	);

	flush_rounds(&buffer, STARVATION_FLUSHES);
	fill(&buffer, 400..550);
	drain(&buffer);
	buffer.evict_to_capacity();
	assert_eq!(entries_of(&buffer, OP_B), 0, "a row untouched for two starved passes must leave memory");
}

#[test]
fn a_small_tombstone_sweep_does_not_restart_the_starvation_schedule() {
	let buffer = Resident::with_limits(ResidentLimits {
		tombstones: 8,
		..ResidentLimits::default()
	});
	buffer.attach_evictor(Waker::Silent);
	fill(&buffer, 0..24);
	drain(&buffer);
	for index in 0..24 {
		remove(&buffer, OP_A, key(&format!("k{index}")));
	}
	drain(&buffer);
	flush_rounds(&buffer, 3);
	let flushes = buffer.shared().slot(OP_A).expect("slot").inner.lock().flushes_since_swept;
	assert!(flushes > 0, "the fixture must have flushes on the schedule");

	buffer.evict_to_capacity();
	buffer.evict_to_capacity();

	assert_eq!(
		buffer.shared().slot(OP_A).expect("slot").inner.lock().flushes_since_swept,
		flushes,
		"a sweep that only paid a tombstone overage reset the schedule"
	);
}

#[test]
fn an_operator_that_cannot_get_under_its_cap_stays_quiet_until_the_next_flush() {
	let buffer = local_cap_fixture();
	drain(&buffer);
	fill(&buffer, 0..150);
	let (evicted, _) = buffer.evict_to_capacity();
	assert_eq!(evicted, 0, "dirty rows must never be evicted");
	let wakes = buffer.metrics().evict_wakes;

	fill(&buffer, 150..170);
	assert_eq!(buffer.metrics().evict_wakes, wakes, "a parked operator woke the evictor before a flush");

	drain(&buffer);
	assert_eq!(buffer.metrics().evict_wakes, wakes + 1, "the settle must wake the evictor exactly once");
	buffer.evict_to_capacity();
	assert!(
		footprint_of(&buffer, OP_A) <= local_cap(&buffer),
		"the woken sweep must bring the operator under its cap"
	);
}

#[test]
fn a_sweep_hands_over_every_row_it_evicted() {
	let buffer = local_cap_fixture();
	fill(&buffer, 0..150);
	drain(&buffer);

	let (evicted, _) = buffer.evict_to_capacity();

	assert!(evicted > 0, "the fixture must evict something, or this test proves nothing");
	let slot = buffer.shared().slot(OP_A).expect("slot");
	assert!(slot.inner.lock().buckets.take_evicted().is_empty(), "evicted rows stayed behind after the sweep");
}

impl Resident {
	pub(crate) fn flushing_entries(&self) -> usize {
		let mut total = 0usize;
		for operator in self.shared.operators() {
			let Some(slot) = self.shared.slot(operator) else {
				continue;
			};
			let inner = slot.inner.lock();
			total += inner.buckets.flushing_count();
		}
		total
	}
}

impl Resident {
	pub(crate) fn set_persist_interlock(&self, interlock: PersistInterlock) {
		*self.shared.persist_interlock.lock() = Some(interlock);
	}

	pub(crate) fn set_stage_interlock(&self, interlock: PersistInterlock) {
		*self.shared.stage_interlock.lock() = Some(interlock);
	}
}

pub(crate) type PersistInterlock = Box<dyn Fn() + Send + Sync>;

fn forgets_of(operator: OperatorId, groups: &[u128]) -> Vec<(OperatorId, GroupId)> {
	groups.iter().map(|seed| (operator, GroupId::hashed(Hash128(*seed)))).collect()
}

fn forget_batch(buffer: &Resident, operator: OperatorId, groups: &[u128]) {
	buffer.apply_batch_with_checkpoints(&[], &[], &[], &forgets_of(operator, groups), Some(next_lsn()));
}

#[test]
fn an_applied_forget_names_every_group_in_the_batch_and_writes_no_row() {
	// A group the flush misses keeps its rows in memory and on disk after its window closed.
	let buffer = Resident::new();
	forget_batch(&buffer, OP_A, &[7, 8, 9]);

	let batch = buffer.take_for_flush().expect("a forget alone must make a batch");

	let mut forgotten = batch.forgotten.clone();
	forgotten.sort();
	let mut expected = forgets_of(OP_A, &[7, 8, 9]);
	expected.sort();
	assert_eq!(forgotten, expected);
	assert!(batch.writes.is_empty(), "a forget is an instruction, not stored state");
}

#[test]
fn a_forget_alone_keeps_the_buffer_pending_until_it_is_flushed() {
	// An idle check that misses a forget lets the floor pass its lsn, so a restart never forgets the group.
	let buffer = Resident::new();
	forget_batch(&buffer, OP_A, &[7]);

	assert!(buffer.pending(), "a staged forget is pending work");
	let batch = buffer.take_for_flush().expect("a forget alone must make a batch");
	buffer.settle_flush(batch);
	assert!(!buffer.pending(), "a flushed forget must not keep the buffer pending");
	assert!(buffer.take_for_flush().is_none(), "a flushed forget must not be named again");
}

#[test]
fn the_same_forget_applied_twice_is_named_once_in_the_batch() {
	// A commit log replay re-applies a forget the live path already applied; naming it twice doubles the work.
	let buffer = Resident::new();
	forget_batch(&buffer, OP_A, &[7]);
	forget_batch(&buffer, OP_A, &[7]);

	let batch = buffer.take_for_flush().expect("a forget alone must make a batch");

	assert_eq!(batch.forgotten, forgets_of(OP_A, &[7]));
}

#[test]
fn a_forget_applied_while_the_rows_freeze_lands_in_the_batch_whose_saved_lsn_covers_it() {
	// A forget left out of a batch whose saved lsn covers it is lost, since the floor moves past its record.
	let buffer = Resident::new();
	buffer.attach_sinks(
		PersistentTier::Testing(TestingPersistent::new(Arc::new(NoFaults))),
		OperatorRangeTier::Absent,
		Some(Arc::new(SilentFloor)),
	);
	set(&buffer, OP_A, key("k"), row("v"));
	let late = next_lsn();
	let writer = buffer.clone();
	buffer.set_stage_interlock(Box::new(move || {
		writer.apply_batch_with_checkpoints(&[], &[], &[], &forgets_of(OP_A, &[7]), Some(late))
	}));

	let batch = buffer.take_for_flush().expect("the seeded buffer yields a batch");

	assert_eq!(batch.through, Some(late), "precondition: the saved lsn covers the late forget");
	assert_eq!(batch.forgotten, forgets_of(OP_A, &[7]));
}

struct SilentFloor;

impl WalFloorCheckpoint for SilentFloor {
	fn make_durable(&self, _through: Lsn) -> Result<(), ValueError> {
		Ok(())
	}

	fn saved_through(&self, _through: Lsn) -> Result<(), ValueError> {
		Ok(())
	}

	fn durable_head(&self) -> Result<Option<Lsn>, ValueError> {
		Ok(None)
	}

	fn appended_head(&self) -> Result<Option<Lsn>, ValueError> {
		Ok(None)
	}
}

#[test]
fn forgets_of_two_operators_forget_only_their_own_groups() {
	// Mixing operators would forget a live group of the other operator that shares the group id.
	let buffer = Resident::new();
	forget_batch(&buffer, OP_A, &[7]);
	forget_batch(&buffer, OP_B, &[8]);

	let batch = buffer.take_for_flush().expect("the at-flush rows make a batch");

	let mut forgotten = batch.forgotten.clone();
	forgotten.sort();
	let mut expected = vec![(OP_A, GroupId::hashed(Hash128(7))), (OP_B, GroupId::hashed(Hash128(8)))];
	expected.sort();
	assert_eq!(forgotten, expected);
}

fn queue_key(row_number: u64) -> Vec<u8> {
	RowTtlEntryKey {
		due: Asc(DateTime::from_order(10)),
		row: Asc(RowNumber(row_number)),
	}
	.to_suffix_bytes()
}

fn queue_upserts(batch: &FlushBatch, operator: OperatorId) -> Vec<(Vec<u8>, EncodedPodRow)> {
	// The upserts the batch carries for one operator's row ttl queue, as raw key bytes.
	batch.operator_queues
		.iter()
		.filter(|flush| flush.operator == operator && flush.queue == KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY)
		.flat_map(|flush| flush.changes.upserts.iter().map(|(key, row)| (key.as_slice().to_vec(), row.clone())))
		.collect()
}

#[test]
fn a_queue_push_during_the_stage_waits_for_the_next_batch() {
	// The queue freeze is taken with the resident freeze, before the saved lsn; a later push joins the next batch.
	let buffer = Resident::new();
	buffer.operator_queues().push(OP_A, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &queue_key(1), row("before"));
	let writer = buffer.clone();
	buffer.set_stage_interlock(Box::new(move || {
		writer.operator_queues().push(
			OP_A,
			KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY,
			&queue_key(2),
			row("during"),
		)
	}));

	let first = buffer.take_for_flush().expect("a queue change alone is worth a batch");
	assert_eq!(
		queue_upserts(&first, OP_A),
		vec![(queue_key(1), row("before"))],
		"the batch carries the queue as it was at the freeze, not the push made while staging"
	);
	buffer.settle_flush(first);
	assert!(buffer.pending(), "the push made while staging must keep the buffer pending");

	let second = buffer.take_for_flush().expect("the push during the stage makes the next batch");
	assert_eq!(queue_upserts(&second, OP_A), vec![(queue_key(2), row("during"))]);
	buffer.settle_flush(second);
	assert!(!buffer.pending());
}

#[test]
fn a_dropped_operator_whose_queue_is_pushed_again_keeps_the_new_rows() {
	// The flush txn deletes a dropped operator's queue rows first; rows pushed after the drop must survive.
	let tier = PersistentTier::Testing(TestingPersistent::new(Arc::new(NoFaults)));
	let buffer = Resident::new();
	buffer.attach_sinks(tier.clone(), OperatorRangeTier::Absent, None);
	buffer.operator_queues().push(OP_A, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &queue_key(1), row("old"));
	buffer.operator_queues().push(OP_A, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &queue_key(2), row("old"));
	buffer.flush_all();

	buffer.operator_queues().drop_operator(OP_A);
	buffer.record_drop(DropMarker::OperatorState(OP_A));
	buffer.operator_queues().push(OP_A, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &queue_key(1), row("new"));
	buffer.flush_all();

	let reloaded = OperatorQueueStore::default();
	reloaded.load(&tier);
	let queue = reloaded.snapshot(OP_A, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	assert_eq!(queue.get(&queue_key(1)), Some(&row("new")), "the row pushed after the drop must be on disk");
	assert!(queue.get(&queue_key(2)).is_none(), "the dropped row must be gone");
	assert_eq!(queue.entries(), 1);
}

#[test]
fn the_queue_baseline_moves_only_after_its_rows_reach_sqlite() {
	// A baseline settled before the persist hides what a failed persist never wrote from every later diff.
	let tier = PersistentTier::Testing(TestingPersistent::new(Arc::new(NoFaults)));
	let buffer = Resident::new();
	buffer.attach_sinks(tier.clone(), OperatorRangeTier::Absent, None);
	buffer.operator_queues().push(OP_A, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &queue_key(1), row("lost"));
	buffer.set_persist_interlock(Box::new(|| panic!("the persist dies before sqlite sees the batch")));

	let died = panic::catch_unwind(AssertUnwindSafe(|| buffer.flush_all()));
	assert!(died.is_err(), "precondition: the persist must die, or nothing was withheld from sqlite");
	buffer.operator_queues().push(OP_A, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY, &queue_key(2), row("next"));
	buffer.flush_all();

	let reloaded = OperatorQueueStore::default();
	reloaded.load(&tier);
	let queue = reloaded.snapshot(OP_A, KeyspaceId::OPERATOR_QUEUE_ROW_TTL_ENTRY);
	assert_eq!(
		queue.get(&queue_key(1)),
		Some(&row("lost")),
		"the push the failed persist withheld never reached sqlite"
	);
	assert_eq!(queue.get(&queue_key(2)), Some(&row("next")));
	assert_eq!(queue.entries(), 2);
}
