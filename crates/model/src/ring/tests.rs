// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	panic::{AssertUnwindSafe, catch_unwind},
};

use reifydb_codec::row::{
	ringbuffer::EncodedRingBufferRow,
	shape::{RowFamily, RowShape, id::RowShapeId, registered::RegisteredRowShape},
};
use reifydb_value::value::{datetime::DateTime, value_type::ValueType};

use super::*;

#[derive(Default)]
struct MemoryStore {
	metadata: HashMap<Option<Partition>, RingBufferMetadata>,
	rows: HashMap<(Option<Partition>, RowNumber), EncodedBytes>,
	next_base: u64,
	reads: Vec<(Option<Partition>, RowNumber)>,
	metadata_calls: usize,
	rows_calls: usize,
}

impl RingRead for MemoryStore {
	fn metadata(
		&mut self,
		partitions: &[Option<Partition>],
	) -> Result<Vec<Option<RingBufferMetadata>>, ValueError> {
		self.metadata_calls += 1;
		Ok(partitions.iter().map(|partition| self.metadata.get(partition).copied()).collect())
	}

	fn rows(&mut self, rows: &[(Option<Partition>, RowNumber)]) -> Result<Vec<Option<EncodedBytes>>, ValueError> {
		self.rows_calls += 1;
		self.reads.extend_from_slice(rows);
		Ok(rows.iter().map(|key| self.rows.get(key).cloned()).collect())
	}

	fn oldest(
		&mut self,
		partition: Option<Partition>,
		after: Option<RowNumber>,
		limit: usize,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let mut found: Vec<(RowNumber, EncodedBytes)> = self
			.rows
			.iter()
			.filter(|&(&(ref owner, row), _)| {
				*owner == partition && after.is_none_or(|after| row.0 > after.0)
			})
			.map(|((_, row), bytes)| (*row, bytes.clone()))
			.collect();
		found.sort_by_key(|&(row, _)| row.0);
		found.truncate(limit);
		self.reads.extend(found.iter().map(|&(row, _)| (partition.clone(), row)));
		Ok(found)
	}
}

impl RingStore for MemoryStore {
	fn reserve(&mut self, batch_count: u64) -> Result<u64, ValueError> {
		let base = self.next_base.max(100);
		self.next_base = base + batch_count;
		Ok(base)
	}
}

fn live_rows(store: &mut impl RingRead, partition: Option<Partition>) -> Vec<RowNumber> {
	let Some(metadata) = store.metadata(&[partition.clone()]).unwrap().pop().flatten() else {
		return Vec::new();
	};
	let after = metadata.head.checked_sub(1).map(RowNumber);
	store.oldest(partition, after, 1024).unwrap().into_iter().map(|(row, _)| row).collect()
}

fn row(sequence: u64, time: Option<i64>) -> EncodedBytes {
	let shape = RowShape::testing(RowFamily::RingBuffer, &[ValueType::Int32]);
	let mut builder = RegisteredRowShape::new(shape.clone(), RowShapeId(1)).allocate_ringbuffer();
	builder.set_sequence(sequence);
	if let Some(time) = time {
		builder.set_time(DateTime::from_millis(time));
	}
	builder.freeze().into_bytes()
}

fn sequence_of(bytes: &EncodedBytes) -> u64 {
	EncodedRingBufferRow::view(bytes).sequence()
}

fn insert(store: &mut MemoryStore, capacity: u64, partition: Option<Partition>, times: &[i64]) -> Vec<Placement> {
	let mut ring = Ring::new(capacity);
	let first = store.reserve(times.len() as u64).unwrap();
	let rows: Vec<RowNumber> = (first..first + times.len() as u64).map(RowNumber).collect();
	let placed = ring.place(store, &[(partition.clone(), rows)]).unwrap().remove(0);
	for (placement, &time) in placed.iter().zip(times) {
		if let Some(evicted) = &placement.evicted {
			store.rows.remove(&(partition.clone(), evicted.row));
		}
		store.rows.insert((partition.clone(), placement.row), row(placement.row.0, Some(time)));
	}
	apply(store, &ring);
	placed
}

fn apply(store: &mut MemoryStore, ring: &Ring) {
	for write in ring.writes() {
		match write {
			MetadataWrite::Save(partition, metadata) => {
				store.metadata.insert(partition, metadata);
			}
			MetadataWrite::Remove(partition) => {
				store.metadata.remove(&partition);
			}
		}
	}
}

fn delete(store: &mut MemoryStore, capacity: u64, partition: Option<Partition>, rows: &[RowNumber]) {
	let mut ring = Ring::new(capacity);
	ring.remove(store, &[(partition.clone(), rows.to_vec())]).unwrap();
	for row in rows {
		store.rows.remove(&(partition.clone(), *row));
	}
	apply(store, &ring);
}

#[test]
fn an_insert_into_a_full_partition_evicts_the_oldest_row_under_a_fresh_row_number() {
	let mut store = MemoryStore::default();
	let first = insert(&mut store, 1, Some(Partition::from_encoded(&[1])), &[10]);
	let second = insert(&mut store, 1, Some(Partition::from_encoded(&[1])), &[20]);
	assert_eq!(second.len(), 1);
	assert_eq!(second[0].row.0, first[0].row.0 + 1, "an eviction hands the new row a fresh row number");
	let evicted = second[0].evicted.as_ref().expect("an eviction names the evicted row with its bytes");
	assert_eq!(evicted.row, first[0].row, "the victim keeps its own row number");
	assert_eq!(sequence_of(&evicted.bytes), first[0].row.0);
	assert_eq!(store.metadata[&Some(Partition::from_encoded(&[1]))].count, 1, "an eviction keeps the live count");
}

#[test]
fn with_capacity_three_the_evicted_row_is_the_oldest() {
	let mut store = MemoryStore::default();
	let placed = insert(&mut store, 3, None, &[1, 2, 3]);
	let overflow = insert(&mut store, 3, None, &[4]);
	let evicted = overflow[0].evicted.as_ref().unwrap();
	assert_eq!(evicted.row, placed[0].row, "the oldest row is the one evicted");
	assert_eq!(sequence_of(&evicted.bytes), placed[0].row.0);
	assert_eq!(store.metadata[&None].count, 3);
}

#[test]
fn a_delete_reads_only_the_rows_of_its_own_partition() {
	let mut store = MemoryStore::default();
	let a = insert(&mut store, 4, Some(Partition::from_encoded(&[1])), &[1, 2, 3, 4]);
	insert(&mut store, 4, Some(Partition::from_encoded(&[2])), &[1, 2, 3, 4]);
	store.reads.clear();

	delete(&mut store, 4, Some(Partition::from_encoded(&[1])), &[a[2].row]);
	assert_eq!(store.reads, vec![(Some(Partition::from_encoded(&[1])), a[2].row)]);
	assert_eq!(store.metadata[&Some(Partition::from_encoded(&[1]))].count, 3);
	assert_eq!(store.metadata[&Some(Partition::from_encoded(&[2]))].count, 4);
}

#[test]
fn a_delete_of_another_partitions_row_removes_nothing() {
	let mut store = MemoryStore::default();
	insert(&mut store, 2, Some(Partition::from_encoded(&[1])), &[1, 2]);
	let foreign = insert(&mut store, 2, Some(Partition::from_encoded(&[2])), &[3]);
	let mut ring = Ring::new(2);
	let removed = ring
		.remove(&mut store, &[(Some(Partition::from_encoded(&[1])), vec![foreign[0].row])])
		.unwrap()
		.remove(0);
	assert_eq!(removed, vec![None]);
	assert!(ring.writes().is_empty(), "nothing removed, nothing to write");
}

#[test]
fn an_emptied_partition_drops_its_metadata_and_returns_with_fresh_row_numbers() {
	let mut store = MemoryStore::default();
	let first = insert(&mut store, 2, Some(Partition::from_encoded(&[1])), &[1]);
	delete(&mut store, 2, Some(Partition::from_encoded(&[1])), &[first[0].row]);
	assert!(!store.metadata.contains_key(&Some(Partition::from_encoded(&[1]))));
	let again = insert(&mut store, 2, Some(Partition::from_encoded(&[1])), &[2]);
	assert_ne!(again[0].row, first[0].row);
}

#[test]
fn an_emptied_unpartitioned_ring_never_reuses_a_row_number() {
	let mut store = MemoryStore::default();
	let first = insert(&mut store, 2, None, &[1]);
	delete(&mut store, 2, None, &[first[0].row]);
	assert_eq!(store.metadata[&None].count, 0);
	let again = insert(&mut store, 2, None, &[2]);
	assert_eq!(again[0].row.0, first[0].row.0 + 1, "an emptied ring never hands a row number out twice");
}

#[test]
fn rows_in_distinct_partitions_never_share_a_row_number() {
	let mut store = MemoryStore::default();
	let a = insert(&mut store, 3, Some(Partition::from_encoded(&[1])), &[1, 2, 3]);
	let b = insert(&mut store, 3, Some(Partition::from_encoded(&[2])), &[1, 2, 3]);
	for left in &a {
		assert!(b.iter().all(|right| right.row != left.row));
	}
}

#[test]
fn the_oldest_row_is_the_first_live_row_from_the_head_after_an_eviction() {
	let mut store = MemoryStore::default();
	let placed = insert(&mut store, 3, None, &[10, 20, 30]);
	insert(&mut store, 3, None, &[40]);
	delete(&mut store, 3, None, &[placed[1].row]);
	let after = store.metadata[&None].head.checked_sub(1).map(RowNumber);
	let (row, bytes) = store.oldest(None, after, 1).unwrap().remove(0);
	assert_eq!(row, placed[2].row, "the evicted and the deleted rows are skipped");
	assert_eq!(sequence_of(&bytes), placed[2].row.0);
}

#[test]
fn an_insert_after_a_delete_uses_the_room_instead_of_evicting_a_live_row() {
	let mut store = MemoryStore::default();
	let placed = insert(&mut store, 2, None, &[1, 2]);
	delete(&mut store, 2, None, &[placed[0].row]);
	let next = insert(&mut store, 2, None, &[3]);
	assert!(next[0].evicted.is_none(), "the delete made room, so nothing live may be evicted");
	assert_eq!(store.metadata[&None].count, 2, "the ring is full again");
	assert!(store.rows.contains_key(&(None, placed[1].row)), "the surviving row stays live");
}

#[test]
fn a_full_ring_evicts_the_oldest_live_row_skipping_deleted_ones() {
	let mut store = MemoryStore::default();
	let placed = insert(&mut store, 2, None, &[1, 2]);
	delete(&mut store, 2, None, &[placed[0].row]);
	let refill = insert(&mut store, 2, None, &[3]);
	let overflow = insert(&mut store, 2, None, &[4]);
	let evicted = overflow[0].evicted.as_ref().expect("a full ring evicts");
	assert_eq!(evicted.row, placed[1].row, "the oldest live row is evicted");
	assert_eq!(sequence_of(&evicted.bytes), placed[1].row.0);
	assert_ne!(overflow[0].row, refill[0].row);
	assert_eq!(store.metadata[&None].count, 2);
}

#[test]
fn a_batch_larger_than_the_free_room_evicts_only_the_shortfall_oldest_first() {
	let mut store = MemoryStore::default();
	let placed = insert(&mut store, 4, None, &[1, 2, 3]);
	delete(&mut store, 4, None, &[placed[1].row]);
	let batch = insert(&mut store, 4, None, &[4, 5, 6]);
	let evicted: Vec<u64> =
		batch.iter().filter_map(|p| p.evicted.as_ref()).map(|evicted| sequence_of(&evicted.bytes)).collect();
	assert_eq!(evicted, vec![placed[0].row.0], "two rows of room leave a single eviction");
	assert_eq!(store.metadata[&None].count, 4);
	let order: Vec<u64> = live_rows(&mut store, None).into_iter().map(|row| row.0).collect();
	assert_eq!(order, vec![placed[2].row.0, batch[0].row.0, batch[1].row.0, batch[2].row.0]);
}

#[test]
fn removing_the_oldest_row_makes_room_so_the_next_insert_does_not_evict() {
	let mut store = MemoryStore::default();
	let placed = insert(&mut store, 2, None, &[10, 20]);
	delete(&mut store, 2, None, &[placed[0].row]);
	let next = insert(&mut store, 2, None, &[30]);
	assert!(next[0].evicted.is_none());
	assert_eq!(store.metadata[&None].count, 2);
}

#[test]
fn eviction_moves_the_head_to_the_oldest_live_sequence() {
	let mut store = MemoryStore::default();
	insert(&mut store, 3, None, &[1, 2, 3]);
	let overflow = insert(&mut store, 3, None, &[4, 5]);
	let oldest_live = live_rows(&mut store, None)[0].0;
	assert_eq!(store.metadata[&None].head, oldest_live, "two evictions advance the head past both victims");
	assert_eq!(overflow.len(), 2);
}

#[test]
fn a_delete_of_the_head_row_keeps_the_head_a_safe_lower_bound() {
	let mut store = MemoryStore::default();
	let placed = insert(&mut store, 3, None, &[1, 2, 3]);
	insert(&mut store, 3, None, &[4]);
	let head = store.metadata[&None].head;
	delete(&mut store, 3, None, &[placed[1].row]);
	assert_eq!(store.metadata[&None].head, head, "a delete never moves the head");
	assert_eq!(live_rows(&mut store, None)[0], placed[2].row, "the oldest live row is still found from the head");
	let next = insert(&mut store, 3, None, &[5]);
	assert!(next[0].evicted.is_none(), "the delete made room, so nothing is evicted");
	let overflow = insert(&mut store, 3, None, &[6]);
	assert_eq!(sequence_of(&overflow[0].evicted.as_ref().unwrap().bytes), placed[2].row.0);
}

#[test]
fn a_delete_and_an_insert_in_one_session_leave_the_metadata_unwritten() {
	let mut store = MemoryStore::default();
	let placed = insert(&mut store, 2, None, &[1, 2]);
	let mut ring = Ring::new(2);
	ring.remove(&mut store, &[(None, vec![placed[0].row])]).unwrap();
	store.rows.remove(&(None, placed[0].row));
	let first = store.reserve(1).unwrap();
	let next = ring.place(&mut store, &[(None, vec![RowNumber(first)])]).unwrap().remove(0);
	assert!(next[0].evicted.is_none(), "the delete made room");
	assert!(ring.writes().is_empty(), "the count and the head end as loaded");
	store.rows.insert((None, next[0].row), row(next[0].row.0, Some(3)));
	let order: Vec<u64> = live_rows(&mut store, None).into_iter().map(|row| row.0).collect();
	assert_eq!(order, vec![placed[1].row.0, next[0].row.0], "the deleted row leaves and the new row joins");
}

#[test]
fn with_capacity_one_each_insert_evicts_the_previous_row() {
	let mut store = MemoryStore::default();
	let first = insert(&mut store, 1, None, &[1]);
	let second = insert(&mut store, 1, None, &[2]);
	let third = insert(&mut store, 1, None, &[3]);
	let evicted = second[0].evicted.as_ref().expect("a full ring of one evicts");
	assert_eq!(evicted.row, first[0].row);
	assert_eq!(sequence_of(&evicted.bytes), first[0].row.0);
	let evicted = third[0].evicted.as_ref().expect("a full ring of one evicts");
	assert_eq!(evicted.row, second[0].row, "each insert evicts the row placed just before it");
	assert_eq!(sequence_of(&evicted.bytes), second[0].row.0);
	assert_eq!(store.metadata[&None].count, 1);
	assert_eq!(store.metadata[&None].head, third[0].row.0, "the head names the only live row");
}

#[test]
fn with_capacity_one_interleaved_partitions_evict_their_own_row() {
	let mut store = MemoryStore::default();
	insert(&mut store, 1, Some(Partition::from_encoded(&[1])), &[1]);
	let other = insert(&mut store, 1, Some(Partition::from_encoded(&[2])), &[2]);
	let live = insert(&mut store, 1, Some(Partition::from_encoded(&[1])), &[3]);
	let next = insert(&mut store, 1, Some(Partition::from_encoded(&[1])), &[4]);
	let evicted = next[0].evicted.as_ref().expect("a full ring of one evicts");
	assert_eq!(evicted.row, live[0].row, "partition 1 evicts its own live row");
	assert_eq!(sequence_of(&evicted.bytes), live[0].row.0);
	assert!(
		store.rows.contains_key(&(Some(Partition::from_encoded(&[2])), other[0].row)),
		"partition 2 keeps its row"
	);
	assert_eq!(store.metadata[&Some(Partition::from_encoded(&[2]))].count, 1);
}

#[test]
fn with_capacity_one_an_insert_after_a_delete_does_not_evict_and_the_next_one_does() {
	let mut store = MemoryStore::default();
	let first = insert(&mut store, 1, None, &[1]);
	delete(&mut store, 1, None, &[first[0].row]);
	let refill = insert(&mut store, 1, None, &[2]);
	assert!(refill[0].evicted.is_none(), "the delete made room");
	let next = insert(&mut store, 1, None, &[3]);
	let evicted = next[0].evicted.as_ref().expect("a full ring of one evicts");
	assert_eq!(evicted.row, refill[0].row);
	assert_eq!(store.metadata[&None].count, 1);
}

#[test]
fn with_capacity_one_a_missing_head_row_is_corrupt_metadata() {
	let mut store = MemoryStore::default();
	let placed = insert(&mut store, 1, None, &[1]);
	store.rows.remove(&(None, placed[0].row));
	let mut ring = Ring::new(1);
	let first = store.reserve(1).unwrap();
	let err = ring.place(&mut store, &[(None, vec![RowNumber(first)])]).unwrap_err();
	assert_eq!(err.0.code, "INTERNAL_ERROR");
	assert!(err.0.message.contains("must evict 1 rows but holds only 0 live rows"));
}

#[test]
fn placing_rows_with_gaps_evicts_the_oldest_given_row_first() {
	let mut store = MemoryStore::default();
	insert(&mut store, 2, None, &[1, 2]);
	let mut ring = Ring::new(2);
	let placed = ring.place(&mut store, &[(None, vec![RowNumber(110), RowNumber(113)])]).unwrap().remove(0);
	for placement in &placed {
		store.rows.remove(&(None, placement.evicted.as_ref().expect("a full ring evicts").row));
		store.rows.insert((None, placement.row), row(placement.row.0, Some(3)));
	}
	apply(&mut store, &ring);

	let mut ring = Ring::new(2);
	let next = ring.place(&mut store, &[(None, vec![RowNumber(120)])]).unwrap().remove(0);
	assert_eq!(next[0].evicted.as_ref().map(|evicted| evicted.row), Some(RowNumber(110)));
}

fn numbers(store: &mut MemoryStore, count: u64) -> Vec<RowNumber> {
	let first = store.reserve(count).unwrap();
	(first..first + count).map(RowNumber).collect()
}

#[test]
fn a_place_across_partitions_reads_metadata_once() {
	let (a, b, fresh) = (
		Some(Partition::from_encoded(&[1])),
		Some(Partition::from_encoded(&[2])),
		Some(Partition::from_encoded(&[3])),
	);
	let mut store = MemoryStore::default();
	let in_a = insert(&mut store, 2, a.clone(), &[1, 2]);
	let in_b = insert(&mut store, 2, b.clone(), &[1, 2]);
	let rows = numbers(&mut store, 4);
	store.metadata_calls = 0;
	let mut ring = Ring::new(2);
	let placed = ring
		.place(&mut store, &[(a, vec![rows[0]]), (fresh, vec![rows[1], rows[2]]), (b, vec![rows[3]])])
		.unwrap();
	assert_eq!(store.metadata_calls, 1);
	assert_eq!(placed.len(), 3, "one answer per request, in request order");
	assert_eq!(placed[0][0].row, rows[0]);
	assert_eq!(placed[0][0].evicted.as_ref().unwrap().row, in_a[0].row);
	assert_eq!(placed[1].len(), 2);
	assert!(placed[1].iter().all(|placement| placement.evicted.is_none()), "a fresh partition evicts nothing");
	assert_eq!(placed[2][0].row, rows[3]);
	assert_eq!(placed[2][0].evicted.as_ref().unwrap().row, in_b[0].row);
}

#[test]
fn a_batched_place_matches_one_place_per_partition() {
	let (a, b) = (Some(Partition::from_encoded(&[1])), Some(Partition::from_encoded(&[2])));
	let mut batched = MemoryStore::default();
	insert(&mut batched, 3, a.clone(), &[1, 2, 3]);
	insert(&mut batched, 3, b.clone(), &[1]);
	let mut single = MemoryStore::default();
	insert(&mut single, 3, a.clone(), &[1, 2, 3]);
	insert(&mut single, 3, b.clone(), &[1]);

	let rows = numbers(&mut batched, 4);
	let mut ring = Ring::new(3);
	let together =
		ring.place(&mut batched, &[(a.clone(), rows[..2].to_vec()), (b.clone(), rows[2..].to_vec())]).unwrap();
	apply(&mut batched, &ring);
	let mut apart = Vec::new();
	for partition in [a, b] {
		let rows = numbers(&mut single, 2);
		let mut ring = Ring::new(3);
		apart.push(ring.place(&mut single, &[(partition, rows)]).unwrap().remove(0));
		apply(&mut single, &ring);
	}
	assert_eq!(together, apart);
	assert_eq!(batched.metadata, single.metadata);
}

#[test]
fn a_remove_across_partitions_reads_metadata_once_and_rows_once() {
	let (a, b, missing) = (
		Some(Partition::from_encoded(&[1])),
		Some(Partition::from_encoded(&[2])),
		Some(Partition::from_encoded(&[3])),
	);
	let mut store = MemoryStore::default();
	let in_a = insert(&mut store, 3, a.clone(), &[1, 2, 3]);
	let in_b = insert(&mut store, 3, b.clone(), &[1, 2]);
	store.metadata_calls = 0;
	store.rows_calls = 0;
	let mut ring = Ring::new(3);
	let removed = ring
		.remove(
			&mut store,
			&[
				(a.clone(), vec![in_a[1].row, in_b[0].row]),
				(missing, vec![in_a[0].row]),
				(b.clone(), vec![in_b[1].row]),
			],
		)
		.unwrap();
	assert_eq!(store.metadata_calls, 1);
	assert_eq!(store.rows_calls, 1);
	assert_eq!(sequence_of(removed[0][0].as_ref().unwrap()), in_a[1].row.0);
	assert!(removed[0][1].is_none(), "a row of another partition is never removed from this one");
	assert_eq!(removed[1], vec![None], "a partition with no metadata holds nothing");
	assert_eq!(sequence_of(removed[2][0].as_ref().unwrap()), in_b[1].row.0);
	for (partition, row) in [(a.clone(), in_a[1].row), (b.clone(), in_b[1].row)] {
		store.rows.remove(&(partition, row));
	}
	apply(&mut store, &ring);
	assert_eq!(store.metadata[&a].count, 2);
	assert_eq!(store.metadata[&b].count, 1);
}

#[test]
fn a_place_naming_one_partition_twice_is_refused() {
	let mut store = MemoryStore::default();
	insert(&mut store, 2, None, &[1, 2]);
	let rows = numbers(&mut store, 2);
	let mut ring = Ring::new(2);
	let result = catch_unwind(AssertUnwindSafe(|| {
		ring.place(&mut store, &[(None, vec![rows[0]]), (None, vec![rows[1]])])
	}));
	assert!(result.is_err());
}

#[test]
fn a_remove_naming_one_partition_twice_is_refused() {
	let mut store = MemoryStore::default();
	let placed = insert(&mut store, 2, None, &[1, 2]);
	let mut ring = Ring::new(2);
	let rows = vec![placed[0].row];
	let result = catch_unwind(AssertUnwindSafe(|| {
		ring.remove(&mut store, &[(None, rows.clone()), (None, rows.clone())])
	}));
	assert!(result.is_err());
}

#[test]
fn a_preload_reads_every_partition_in_one_call_and_a_remove_reads_no_more_metadata() {
	let (a, b) = (Some(Partition::from_encoded(&[1])), Some(Partition::from_encoded(&[2])));
	let mut store = MemoryStore::default();
	let oldest_a = insert(&mut store, 2, a.clone(), &[10, 20])[0].row;
	let oldest_b = insert(&mut store, 2, b.clone(), &[10, 20])[0].row;
	store.metadata_calls = 0;
	let mut ring = Ring::new(2);
	ring.preload(&mut store, &[a.clone(), b.clone(), a.clone()]).unwrap();
	assert_eq!(store.metadata_calls, 1);
	for (partition, row) in [(a.clone(), oldest_a), (b.clone(), oldest_b)] {
		assert!(ring.remove(&mut store, &[(partition, vec![row])]).unwrap()[0][0].is_some());
	}
	ring.preload(&mut store, &[a, b]).unwrap();
	assert_eq!(store.metadata_calls, 1, "tracked partitions are never read again");
}

fn ring_metadata(count: u64, head: u64) -> RingBufferMetadata {
	RingBufferMetadata {
		count,
		head,
	}
}

fn added(seen: RingBufferMetadata, count: u64, lowest: u64) -> RingChange {
	RingChange {
		seen,
		written: ring_metadata(seen.count + count, seen.head),
		peak: count,
		lowest_added: Some(RowNumber(lowest)),
		pushed_out: false,
	}
}

#[test]
fn a_ring_change_counts_on_top_of_the_newest_row() {
	// Saving the count the writer computed would lose every row stored since it read the ring.
	let change = added(ring_metadata(3, 1), 2, 10);
	assert_eq!(change.apply(10, false, Some(ring_metadata(7, 1))), RingMerged::Save(ring_metadata(9, 1)));
}

#[test]
fn a_ring_change_that_no_longer_fits_conflicts() {
	// Counting past the capacity would leave rows no eviction ever finds.
	let change = added(ring_metadata(3, 1), 2, 10);
	assert_eq!(change.apply(10, false, Some(ring_metadata(8, 1))), RingMerged::Save(ring_metadata(10, 1)));
	assert_eq!(change.apply(10, false, Some(ring_metadata(9, 1))), RingMerged::Conflict);
}

#[test]
fn a_ring_change_that_pushed_out_rows_conflicts_once_the_count_moved() {
	// With room made meanwhile nothing had to be pushed out, so storing it would drop rows without need.
	let change = RingChange {
		seen: ring_metadata(10, 1),
		written: ring_metadata(10, 3),
		peak: 0,
		lowest_added: Some(RowNumber(11)),
		pushed_out: true,
	};
	assert_eq!(change.apply(10, false, Some(ring_metadata(10, 1))), RingMerged::Save(ring_metadata(10, 3)));
	assert_eq!(change.apply(10, false, Some(ring_metadata(5, 1))), RingMerged::Conflict);
}

#[test]
fn a_ring_change_never_moves_the_head_past_a_row_it_stores() {
	// A row below the head is never found again, so the ring would look corrupt at its next eviction.
	let change = added(ring_metadata(0, 1), 2, 4);
	assert_eq!(change.apply(10, false, Some(ring_metadata(3, 50))), RingMerged::Save(ring_metadata(5, 4)));
	assert_eq!(change.apply(10, true, None), RingMerged::Save(ring_metadata(2, 4)));
}

#[test]
fn a_ring_change_that_empties_a_partition_removes_it_only_if_it_is_empty() {
	// Removing the row of a partition another writer just filled would hide the rows of that writer.
	let emptied = RingChange {
		seen: ring_metadata(2, 1),
		written: ring_metadata(0, 1),
		peak: 0,
		lowest_added: None,
		pushed_out: false,
	};
	assert_eq!(emptied.apply(10, true, Some(ring_metadata(2, 1))), RingMerged::Remove);
	assert_eq!(emptied.apply(10, false, Some(ring_metadata(2, 1))), RingMerged::Save(ring_metadata(0, 1)));
	assert_eq!(emptied.apply(10, true, Some(ring_metadata(3, 1))), RingMerged::Conflict);
}

#[test]
fn a_ring_change_on_a_dropped_ring_conflicts() {
	// An unpartitioned ring keeps its row for life, so a missing row means the ring is gone.
	let change = added(ring_metadata(0, 1), 1, 1);
	assert_eq!(change.apply(10, false, None), RingMerged::Conflict);
}

#[test]
fn the_first_row_of_a_ring_of_one_becomes_its_head() {
	// A head left at zero never finds the row again, so the next insert would call the ring corrupt.
	let mut store = MemoryStore::default();
	store.metadata.insert(None, RingBufferMetadata::default());
	let mut ring = Ring::new(1);
	let row = store.reserve(1).unwrap();
	ring.place(&mut store, &[(None, vec![RowNumber(row)])]).unwrap();
	let (_, change) = ring.changes().pop().expect("the placement changes the ring");
	assert_eq!(change.apply(1, false, change.seen.into()), RingMerged::Save(ring_metadata(1, row)));
}

#[test]
fn the_head_of_a_ring_of_one_names_its_only_row() {
	// With capacity one the head is read as the stored row itself, not as a lower bound.
	let mut store = MemoryStore::default();
	insert(&mut store, 1, None, &[1]);
	let mut ring = Ring::new(1);
	let row = store.reserve(1).unwrap();
	ring.place(&mut store, &[(None, vec![RowNumber(row)])]).unwrap();
	let (_, change) = ring.changes().pop().expect("the placement changes the ring");
	assert_eq!(change.apply(1, false, change.seen.into()), RingMerged::Save(ring_metadata(1, row)));
}

#[test]
fn a_ring_reports_the_most_rows_it_held_at_once() {
	// Rows added before a delete of the same transaction must fit too, not only what is left at the end.
	let mut store = MemoryStore::default();
	let mut ring = Ring::new(5);
	let first = store.reserve(3).unwrap();
	let rows: Vec<RowNumber> = (first..first + 3).map(RowNumber).collect();
	ring.place(&mut store, &[(None, rows.clone())]).unwrap();
	for &number in &rows {
		store.rows.insert((None, number), row(number.0, None));
	}
	ring.remove(&mut store, &[(None, rows[..2].to_vec())]).unwrap();

	let changes = ring.changes();

	assert_eq!(changes.len(), 1);
	assert_eq!((changes[0].1.written.count, changes[0].1.peak), (1, 3));
	assert_eq!(changes[0].1.lowest_added, Some(RowNumber(first)));
	assert!(!changes[0].1.pushed_out);
}

#[test]
fn an_untouched_ring_reports_no_change() {
	// Reporting it would make a pure reader write the shared row.
	let mut store = MemoryStore::default();
	insert(&mut store, 5, None, &[1]);
	let mut ring = Ring::new(5);
	ring.metadata(&mut store, None).unwrap();
	assert!(ring.changes().is_empty());
}
