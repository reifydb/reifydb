// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_core::{
	common::CommitVersion,
	interface::{
		catalog::{id::object::TableId, storage::StorageId},
		store::EntryLayout,
	},
	key::{
		row::{RowKey, StorageRowKey},
		series::SeriesRowKey,
		typed::range::KeyRange,
	},
};
use reifydb_store::coverage::plan::{Segment, gap_guard::GapGuard};
use reifydb_store_commit::{MultiVersionScope, RangeCursor, RawEntry};
use reifydb_value::{byte_size::ByteSize, util::cowvec::CowVec, value::row_number::RowNumber};

use super::{
	Edge, EncodedKey, EntryKind, MultiDomain, MultiRangeConfig, MultiRangeTier, PartitionId, ROW_BUCKET_SHIFT,
	RangeDomain, ServedChunk, narrow, narrow_bound,
};

const STORAGE: StorageId = StorageId::Table(TableId::persistent(1));
const NEIGHBOUR: StorageId = StorageId::Table(TableId::persistent(0));

const BUCKET: u64 = 1 << ROW_BUCKET_SHIFT;
const FAR: u64 = 1 << 63;

fn tier() -> MultiRangeTier {
	MultiRangeTier::new(MultiRangeConfig {
		total_bytes: Some(ByteSize::from_mib(4)),
		shards: 4,
		gap_guard: GapGuard::DEFAULT,
	})
	.expect("a tier with a byte budget must be constructed")
}

fn tight() -> MultiRangeTier {
	MultiRangeTier::new(MultiRangeConfig {
		total_bytes: Some(ByteSize::from_kib(4)),
		shards: 1,
		gap_guard: GapGuard::DEFAULT,
	})
	.expect("a tier with a byte budget must be constructed")
}

fn row(n: u64) -> EncodedKey {
	RowKey {
		storage: STORAGE,
		row: RowNumber(n),
	}
	.encode()
}

fn key(n: u64) -> StorageRowKey {
	StorageRowKey::new(RowNumber(n))
}

fn series(n: u64) -> EncodedKey {
	SeriesRowKey {
		storage: STORAGE,
		variant_tag: None,
		key: n,
		sequence: 0,
	}
	.encode()
}

fn source() -> EntryKind {
	EntryKind::Source(STORAGE, EntryLayout::Row)
}

fn entry(n: u64, version: u64) -> RawEntry {
	RawEntry {
		key: row(n),
		version: CommitVersion(version),
		value: Some(CowVec::new(version.to_be_bytes().to_vec())),
	}
}

fn newest() -> MultiVersionScope {
	MultiVersionScope::AsOf {
		read: CommitVersion(u64::MAX),
	}
}

fn storage_start() -> EncodedKey {
	RowKey::storage_start(STORAGE)
}

fn storage_end() -> EncodedKey {
	RowKey::storage_end(STORAGE)
}

fn materialize_from_prefix(tier: &MultiRangeTier, rows: &[u64], version: u64) {
	let entries: Vec<RawEntry> = rows.iter().map(|n| entry(*n, version)).collect();
	tier.materialize_scanned_chunk(
		source(),
		&storage_start(),
		&storage_end(),
		&entries,
		tier.head_token(),
		tier.retractions(),
	);
}

fn serve_whole_storage(tier: &MultiRangeTier, cursor: &mut RangeCursor) -> ServedChunk {
	tier.serve_persistent_chunk(
		source(),
		cursor,
		storage_start().as_slice(),
		storage_end().as_slice(),
		newest(),
		64,
		false,
	)
}

fn head_advances(tier: &MultiRangeTier) -> u64 {
	tier.serve_metrics().iter().map(|shard| shard.head_advances).sum()
}

fn serve(tier: &MultiRangeTier, cursor: &mut RangeCursor, lo_row: u64, hi_row: u64, batch: usize) -> ServedChunk {
	let start = row(hi_row);
	let end = row(lo_row);
	tier.serve_persistent_chunk(source(), cursor, start.as_slice(), end.as_slice(), newest(), batch, false)
}

fn rows_of(chunk: &ServedChunk) -> Vec<u64> {
	match chunk {
		ServedChunk::Served(batch) => batch
			.entries
			.iter()
			.map(|e| RowKey::decode(&e.key).expect("a served row key must decode").row.0)
			.collect(),
		ServedChunk::Gap => panic!("expected a served chunk, got a gap"),
	}
}

fn is_gap(chunk: &ServedChunk) -> bool {
	matches!(chunk, ServedChunk::Gap)
}

fn fill_bucket(tier: &MultiRangeTier, bucket: u64, rows: &[u64], version: u64) {
	let base = bucket * BUCKET;
	let mut entries: Vec<RawEntry> = rows.iter().map(|n| entry(*n, version)).collect();
	entries.sort_by(|left, right| left.key.cmp(&right.key));
	assert!(
		tier.materialize_scanned_chunk(
			source(),
			&row(base + BUCKET - 1),
			&row(base),
			&entries,
			tier.head_token(),
			tier.retractions(),
		),
		"a whole-bucket chunk must publish its claim"
	);
}

#[test]
fn a_write_into_a_partition_no_claim_reached_is_still_seated() {
	let tier = tier();

	tier.insert(source(), RowKey::encoded(STORAGE, 1), CommitVersion(1), Some(CowVec::new(b"v".to_vec())));

	let entries: usize = tier.shard_metrics().iter().map(|shard| shard.entries).sum();
	assert_eq!(entries, 1, "the write was dropped, so a claim taken across it answers the row absent");
}

#[test]
fn a_claim_taken_across_a_declined_write_must_not_answer_that_row_absent() {
	let tier = tier();
	let kind = EntryKind::Source(STORAGE, EntryLayout::Row);
	let flushed = RowKey::encoded(STORAGE, 5);
	let lo = RowKey::encoded(STORAGE, 9);
	let through = RowKey::encoded(STORAGE, 1);
	assert!(lo < through, "row keys encode descending, so the low end of the span is the highest row number");

	tier.insert(kind, flushed.clone(), CommitVersion(1), Some(CowVec::new(b"flushed".to_vec())));

	let stale = [RawEntry {
		key: lo.clone(),
		version: CommitVersion(1),
		value: Some(CowVec::new(b"scanned".to_vec())),
	}];
	assert!(
		tier.materialize_scanned_chunk(kind, &lo, &through, &stale, tier.head_token(), tier.retractions()),
		"the chunk must claim its span, or the test never reaches the case it is here to pin"
	);

	let mut cursor = RangeCursor::new();
	let served = tier.serve_persistent_chunk(
		kind,
		&mut cursor,
		lo.as_slice(),
		through.as_slice(),
		MultiVersionScope::AsOf {
			read: CommitVersion(10),
		},
		32,
		false,
	);
	let ServedChunk::Served(batch) = served else {
		panic!("a claimed span must serve from ram, or the claim bought nothing");
	};
	assert!(
		batch.entries.iter().any(|entry| entry.key == flushed),
		"the claim outranked a flushed row the persistent read never saw, so the row reads as absent"
	);
}

#[test]
fn the_multi_domain_hands_durability_to_ram_rather_than_declining_a_write() {
	assert!(
		MultiDomain::admits_unproven_writes(),
		"multi hands a flushed row to ram unconditionally, or the row is lost between the buffer and the claim"
	);
}

#[test]
fn a_key_the_domain_cannot_attribute_names_no_partition() {
	let stray = EncodedKey::new(vec![0u8, 1, 2]);
	assert_eq!(
		narrow(EntryKind::Source(STORAGE, EntryLayout::Row), &stray),
		None,
		"a key shorter than the band prefix carries no bucket to attribute it by"
	);
	assert_eq!(
		narrow(EntryKind::Multi, &RowKey::encoded(STORAGE, 5)),
		None,
		"a row key under a kind with no row band must not be attributed either"
	);
	assert_eq!(
		narrow(EntryKind::Source(NEIGHBOUR, EntryLayout::Row), &RowKey::encoded(STORAGE, 5)),
		None,
		"a row key of another storage must not be attributed to this one"
	);
}

#[test]
fn an_older_write_must_not_displace_a_newer_resident_row() {
	let tier = tier();
	let kind = EntryKind::Source(STORAGE, EntryLayout::Row);
	let key = RowKey::encoded(STORAGE, 5);
	let through = RowKey::encoded(STORAGE, 1);

	let newer = [RawEntry {
		key: key.clone(),
		version: CommitVersion(5),
		value: Some(CowVec::new(b"v5".to_vec())),
	}];
	assert!(
		tier.materialize_scanned_chunk(kind, &key, &through, &newer, tier.head_token(), tier.retractions()),
		"the chunk must claim its span, or the write below never lands on a resident row"
	);

	tier.insert(kind, key.clone(), CommitVersion(2), Some(CowVec::new(b"v2".to_vec())));

	let mut cursor = RangeCursor::new();
	let served = tier.serve_persistent_chunk(
		kind,
		&mut cursor,
		key.as_slice(),
		through.as_slice(),
		MultiVersionScope::AsOf {
			read: CommitVersion(10),
		},
		32,
		false,
	);
	let ServedChunk::Served(batch) = served else {
		panic!("the claimed span must serve from ram");
	};
	let entry = batch.entries.iter().find(|entry| entry.key == key).expect("the row must still be resident");
	assert_eq!(entry.version, CommitVersion(5), "the older write must not have displaced the newer row");
	assert_eq!(entry.value.as_ref().expect("a value, not a tombstone").as_ref(), b"v5");
}

#[test]
fn evicting_the_partition_the_head_came_from_leaves_the_head_standing() {
	let tier = tight();
	let entries = vec![entry(BUCKET * 4 + 3, 1), entry(BUCKET * 4 + 2, 1), entry(BUCKET * 4 + 1, 1)];
	assert!(
		tier.materialize_scanned_chunk(
			source(),
			&storage_start(),
			&storage_end(),
			&entries,
			tier.head_token(),
			tier.retractions(),
		),
		"the chunk must publish its claim, or the test never reaches the case it is here to pin"
	);
	assert_eq!(
		tier.tier.head(source()),
		Some(Edge::Key(key(BUCKET * 4 + 3))),
		"the materialize must have recorded a head"
	);
	assert!(
		tier.tier.lookup(source(), &key(BUCKET * 4 + 2)).is_some(),
		"the materialize must have published a claim"
	);

	for n in 1..=512 {
		tier.insert(source(), row(n), CommitVersion(1), Some(CowVec::new(vec![n as u8; 8])));
	}

	assert!(
		tier.tier.lookup(source(), &key(BUCKET * 4 + 2)).is_none(),
		"the evicted partition's claim must be withdrawn, or it answers for rows ram no longer holds"
	);
	assert_eq!(
		tier.tier.head(source()),
		Some(Edge::Key(key(BUCKET * 4 + 3))),
		"eviction cannot create a row, so the proof of absence must survive it"
	);
}

#[test]
fn a_row_placed_into_ram_below_the_head_pulls_the_head_back_to_it() {
	let tier = tier();
	tier.tier.raise_head(source(), &Edge::Bottom, &Edge::Top, Some(&key(3)), tier.tier.head_token());

	tier.insert(source(), row(7), CommitVersion(1), Some(CowVec::new(vec![1])));

	assert_eq!(
		tier.tier.head(source()),
		Some(Edge::Key(key(7))),
		"a row placed inside the head span must pull the head back to it"
	);
}

#[test]
fn a_head_raise_that_read_its_token_before_a_withdrawal_publishes_nothing() {
	let tier = tier();
	let token = tier.tier.head_token();

	tier.invalidate(source(), &row(7));

	tier.tier.raise_head(source(), &Edge::Bottom, &Edge::Top, Some(&key(3)), token);
	assert_eq!(tier.tier.head(source()), None, "a head published across a withdrawal");

	tier.tier.raise_head(source(), &Edge::Bottom, &Edge::Top, Some(&key(3)), tier.tier.head_token());
	assert_eq!(tier.tier.head(source()), Some(Edge::Key(key(3))), "a fresh token must publish");
}

#[test]
fn a_head_raised_from_a_read_that_missed_a_flushed_row_never_hides_it() {
	let tier = tier();
	let token = tier.head_token();

	tier.insert(source(), row(126), CommitVersion(126), Some(CowVec::new(vec![1])));

	let stale: Vec<RawEntry> = (1..=125).rev().map(|n| entry(n, n)).collect();
	assert!(
		tier.materialize_scanned_chunk(
			source(),
			&storage_start(),
			&storage_end(),
			&stale,
			token,
			tier.retractions()
		),
		"the chunk must publish its claim, or the test never reaches the case it is here to pin"
	);

	let mut cursor = RangeCursor::new();
	let chunk = serve_whole_storage(&tier, &mut cursor);
	assert!(
		is_gap(&chunk) || rows_of(&chunk).contains(&126),
		"a head raised from a read that predates the flush moved the scan past row 126, which then reads as absent from every tier"
	);
}

#[test]
fn a_scan_below_the_row_band_never_raises_a_head_over_it() {
	let tier = tier();

	assert_eq!(
		narrow_bound(source(), series(9).as_slice()),
		None,
		"a bound below the row band must not resolve to an edge of it"
	);
	assert!(
		!tier.materialize_scanned_chunk(
			source(),
			&series(9),
			&storage_end(),
			&[],
			tier.head_token(),
			tier.retractions()
		),
		"a scan that started below the row band must not be claimed"
	);

	assert_eq!(tier.tier.head(source()), None, "a scan that never entered the row band proved nothing about it");
}

#[test]
fn a_scan_starting_at_a_storage_prefix_serves_once_the_head_names_the_first_row() {
	let tier = tier();
	materialize_from_prefix(&tier, &[3, 2, 1], 10);

	let mut cursor = RangeCursor::new();
	let chunk = serve_whole_storage(&tier, &mut cursor);

	assert_eq!(rows_of(&chunk), vec![3, 2, 1], "the leading chunk of a prefix scan must serve from ram");
	assert!(cursor.is_exhausted(), "the claim reaches the storage end, so nothing is left for persistent");
	assert_eq!(head_advances(&tier), 1, "the serve must be attributed to the head, not to a claim over the prefix");
}

#[test]
fn a_commit_below_the_head_pulls_it_back_and_stops_the_scan_skipping_the_new_row() {
	let tier = tier();
	materialize_from_prefix(&tier, &[3, 2, 1], 10);
	assert_eq!(tier.tier.head(source()), Some(Edge::Key(key(3))), "the materialize must have recorded a head");

	tier.invalidate(source(), &row(7));

	assert_eq!(
		tier.tier.head(source()),
		Some(Edge::Key(key(7))),
		"a row committed inside the head span must pull the head back to it"
	);
	let mut cursor = RangeCursor::new();
	let chunk = serve_whole_storage(&tier, &mut cursor);
	assert!(is_gap(&chunk), "the span the commit landed in is no longer claimed, so the scan must fall through");
	assert!(!cursor.is_exhausted(), "a gap must leave the cursor untouched");
}

#[test]
fn the_head_never_moves_a_scan_past_the_end_of_its_own_range() {
	let tier = tier();
	materialize_from_prefix(&tier, &[3, 2, 1], 10);
	assert_eq!(tier.tier.head(source()), Some(Edge::Key(key(3))), "the materialize must have recorded a head");

	let mut cursor = RangeCursor::new();
	let chunk = serve(&tier, &mut cursor, 5, 9, 64);

	assert!(rows_of(&chunk).is_empty(), "no row of this storage lies in rows five through nine");
	assert!(cursor.is_exhausted(), "the claim spans the whole range, so ram has proven it empty");
	assert_eq!(head_advances(&tier), 0, "the head sorts past this range and must not have been used");
}

#[test]
fn a_range_below_the_row_band_is_never_moved_onto_it_by_the_head() {
	let tier = tier();
	materialize_from_prefix(&tier, &[3, 2, 1], 10);
	tier.insert(source(), series(1), CommitVersion(10), Some(CowVec::new(vec![1])));
	assert!(
		series(1).as_slice() < storage_start().as_slice(),
		"the series band must sort below the row band, or this range never crosses the boundary"
	);

	let mut cursor = RangeCursor::new();
	let chunk = tier.serve_persistent_chunk(
		source(),
		&mut cursor,
		series(9).as_slice(),
		storage_end().as_slice(),
		newest(),
		64,
		false,
	);

	assert!(is_gap(&chunk), "a range starting below the row band must never be answered from a row head");
	assert!(!cursor.is_exhausted(), "a gap must leave the cursor untouched");
	assert_eq!(head_advances(&tier), 0, "the head must not have been applied outside its own band");
}

#[test]
fn an_empty_storage_is_read_from_persistent_once_and_never_again() {
	let tier = tier();

	let mut first = RangeCursor::new();
	assert!(is_gap(&serve_whole_storage(&tier, &mut first)), "nothing is proven before the first scan");

	tier.materialize_scanned_chunk(
		source(),
		&storage_start(),
		&storage_end(),
		&[],
		tier.head_token(),
		tier.retractions(),
	);

	let mut second = RangeCursor::new();
	let chunk = serve_whole_storage(&tier, &mut second);
	assert!(!is_gap(&chunk), "the proven-empty storage must never reach the persistent tier again");
	assert!(rows_of(&chunk).is_empty(), "a proven-empty range must serve no rows");
	assert!(
		second.is_exhausted(),
		"an empty range that is not exhausted hands the scan straight back to persistent"
	);
}

#[test]
fn a_chunk_whose_rows_lie_far_apart_is_claimed_without_walking_the_space_between() {
	let tier = tier();

	materialize_from_prefix(&tier, &[FAR + 1, 3, 2, 1], 1);

	let mut far = RangeCursor::new();
	assert_eq!(rows_of(&serve(&tier, &mut far, FAR, FAR + 2, 8)), vec![FAR + 1], "the far row must serve");
	let mut near = RangeCursor::new();
	assert_eq!(rows_of(&serve(&tier, &mut near, 0, 3, 8)), vec![3, 2, 1], "the near rows must serve");
	assert_eq!(tier.tier.intervals(), 2, "each end must hold its own claim, with the space between unclaimed");
}

#[test]
fn a_short_empty_run_between_two_rows_is_still_claimed() {
	let tier = tier();

	materialize_from_prefix(&tier, &[4 * BUCKET + 1, 1], 1);

	assert_eq!(tier.tier.intervals(), 1, "three empty buckets between two rows must stay inside one claim");
}

#[test]
fn a_long_empty_run_claims_nothing_however_often_it_is_read() {
	let tier = tier();
	let read_the_gap = || {
		tier.materialize_scanned_chunk(
			source(),
			&row(FAR),
			&row(4 * BUCKET),
			&[],
			tier.head_token(),
			tier.retractions(),
		);
	};

	read_the_gap();
	read_the_gap();

	assert_eq!(tier.tier.intervals(), 0, "a run that is too long must leave no claim behind, not even a short one");
}

#[test]
fn a_range_ending_on_the_head_is_never_answered_empty() {
	let tier = tier();
	materialize_from_prefix(&tier, &[5, 3], 10);
	assert_eq!(
		tier.tier.head(source()),
		Some(Edge::Key(key(5))),
		"the materialize must name the first row as the head"
	);

	tier.invalidate(source(), &row(5));
	tier.invalidate(source(), &row(3));

	let mut cursor = RangeCursor::new();
	let chunk = tier.serve_persistent_chunk(
		source(),
		&mut cursor,
		storage_start().as_slice(),
		row(5).as_slice(),
		newest(),
		64,
		false,
	);
	assert!(
		is_gap(&chunk),
		"a range whose last key is the head itself is not proven empty and the persistent tier still owes it"
	);
	assert!(!cursor.is_exhausted(), "a gap must leave the cursor untouched");
}

#[test]
fn a_serve_reports_exhausted_only_when_the_claim_reaches_past_the_range_end() {
	let intact = tier();
	fill_bucket(&intact, 0, &[2, 4, 6], 10);

	let mut whole = RangeCursor::new();
	let chunk = serve(&intact, &mut whole, 0, BUCKET - 1, 64);
	assert_eq!(rows_of(&chunk), vec![6, 4, 2]);
	assert!(whole.is_exhausted(), "a claim spanning the whole range has proven the rest of it empty");

	let punched = tier();
	fill_bucket(&punched, 0, &[2, 4, 6], 10);
	punched.invalidate(source(), &row(1));

	let mut clipped = RangeCursor::new();
	let chunk = serve(&punched, &mut clipped, 0, BUCKET - 1, 64);
	assert_eq!(rows_of(&chunk), vec![6, 4, 2], "the rows below the punched key are the same");
	assert!(
		!clipped.is_exhausted(),
		"the claim now ends at the punched key, so the persistent tier still owes the rest"
	);
}

#[test]
fn a_claim_that_scanned_to_the_storage_end_reports_exhausted_there() {
	let tier = tier();
	materialize_from_prefix(&tier, &[3, 2, 1], 10);

	let mut cursor = RangeCursor::new();
	cursor.advance(row(3));
	let chunk = serve_whole_storage(&tier, &mut cursor);

	assert!(cursor.is_exhausted(), "a claim that scanned to the storage end has proven the rest of it empty");
	assert_eq!(rows_of(&chunk), vec![2, 1]);
}

#[test]
fn a_claim_punched_short_of_the_storage_end_is_not_exhausted() {
	let tier = tier();
	materialize_from_prefix(&tier, &[3, 2, 1], 10);
	tier.invalidate(source(), &row(1));

	let mut cursor = RangeCursor::new();
	cursor.advance(row(3));
	let chunk = serve_whole_storage(&tier, &mut cursor);

	assert!(!cursor.is_exhausted(), "the claim stops at the punched key, which proves nothing past it");
	assert_eq!(rows_of(&chunk), vec![2]);
}

#[test]
fn a_claim_stopping_on_its_last_row_rather_than_past_it_is_not_exhausted() {
	let tier = tier();
	let entries = vec![entry(3, 10), entry(2, 10), entry(1, 10)];
	assert!(
		tier.materialize_scanned_chunk(
			source(),
			&storage_start(),
			&row(1),
			&entries,
			tier.head_token(),
			tier.retractions(),
		),
		"the chunk must publish its claim, or the test never reaches the case it is here to pin"
	);

	let mut cursor = RangeCursor::new();
	cursor.advance(row(3));
	let chunk = serve_whole_storage(&tier, &mut cursor);

	assert!(!cursor.is_exhausted(), "the claim stops on the last row it read, which proves nothing past it");
	assert_eq!(rows_of(&chunk), vec![2, 1]);
}

#[test]
fn a_claim_over_a_partition_that_is_not_the_last_is_not_exhausted_at_the_storage_end() {
	let tier = tier();
	fill_bucket(&tier, 1, &[BUCKET + 1, BUCKET + 2], 10);
	fill_bucket(&tier, 0, &[1, 2], 10);

	let mut cursor = RangeCursor::new();
	cursor.advance(row(BUCKET + 2));
	let chunk = serve_whole_storage(&tier, &mut cursor);

	assert!(!cursor.is_exhausted(), "the lower partition is a separate claim the persistent tier still owes");
	assert_eq!(rows_of(&chunk), vec![BUCKET + 1]);
}

#[test]
fn a_range_reaching_past_the_storage_end_is_never_reported_exhausted() {
	let tier = tier();
	materialize_from_prefix(&tier, &[3, 2, 1], 10);

	let end = RowKey::encoded(NEIGHBOUR, 5);
	let mut cursor = RangeCursor::new();
	cursor.advance(row(3));
	let chunk = tier.serve_persistent_chunk(
		source(),
		&mut cursor,
		storage_start().as_slice(),
		end.as_slice(),
		newest(),
		64,
		false,
	);

	assert!(!cursor.is_exhausted(), "the claim says nothing about the storage the range runs on into");
	assert_eq!(rows_of(&chunk), vec![2, 1]);
	assert!(
		end.as_slice() > storage_end().as_slice(),
		"the range end must really sort past this storage, or the case under test never arose"
	);
}

#[test]
fn a_claim_serves_a_partition_no_longer_covered_end_to_end() {
	let tier = tier();
	fill_bucket(&tier, 0, &[1, 2, 3, 4, 5], 10);
	tier.invalidate(source(), &row(3));

	let mut cursor = RangeCursor::new();
	let chunk = serve(&tier, &mut cursor, 0, BUCKET - 1, 64);

	assert_eq!(
		rows_of(&chunk),
		vec![5, 4],
		"the claim below the punched key must still serve, where a whole-partition claim serves nothing"
	);
	assert!(!cursor.is_exhausted(), "a claim that stops at the punched key has proven nothing beyond it");
}

#[test]
fn a_scan_starting_at_a_storage_prefix_is_not_claimed_and_falls_through() {
	let tier = tier();
	fill_bucket(&tier, 0, &[1, 2, 3], 10);

	let (lo, hi) = (
		narrow_bound(source(), storage_start().as_slice()).expect("a row source narrows its bounds"),
		narrow_bound(source(), storage_end().as_slice()).expect("a row source narrows its bounds"),
	);
	assert_eq!(
		(lo.clone(), hi),
		(Edge::Bottom, Edge::Top),
		"the storage prefix and the storage end are the two edges of the band"
	);
	let range = KeyRange::new(
		Bound::Included(lo.lowest().expect("the bottom edge lowers to the lowest key")),
		Bound::Unbounded,
	);
	let plan = tier.tier.plan_scan(source(), &range).expect("a whole storage must be plannable");
	assert!(
		matches!(plan.segments().first(), Some(Segment::Gap { .. })),
		"a claim reached below the lowest key its materialize observed, down to a prefix nothing proved"
	);

	let mut cursor = RangeCursor::new();
	let chunk = serve_whole_storage(&tier, &mut cursor);
	assert!(is_gap(&chunk), "no claim covers the prefix the scan starts at");

	cursor.advance(row(3));
	let resumed = serve_whole_storage(&tier, &mut cursor);
	assert_eq!(rows_of(&resumed), vec![2, 1], "once the cursor is on a real key the claim serves");
}

#[test]
fn a_series_key_is_never_attributed_to_a_row_partition() {
	assert!(
		series(1).as_slice() < RowKey::storage_start(STORAGE).as_slice(),
		"the series band must sort below the row band"
	);
	assert_eq!(narrow(source(), &series(1)), None, "a series key must name no row partition");
	assert_eq!(
		narrow(source(), &series(u64::MAX)),
		None,
		"no series key of the band may be attributed to a row partition"
	);
	assert_eq!(
		narrow_bound(source(), series(1).as_slice()),
		None,
		"a bound in the series band must resolve to no edge of the row band, or a scan starting there \
		 slides onto rows it never asked for"
	);
}

#[test]
fn the_last_bucket_spans_to_the_top_of_its_own_dimension() {
	for (storage, other) in
		[(STORAGE, NEIGHBOUR), (NEIGHBOUR, STORAGE), (StorageId::Table(TableId::persistent(u64::MAX)), STORAGE)]
	{
		let kind = EntryKind::Source(storage, EntryLayout::Row);
		let last = u64::MAX >> ROW_BUCKET_SHIFT;

		let (_, end) = PartitionId {
			kind,
			bucket: last,
		}
		.span();
		assert!(
			matches!(end, Edge::Top),
			"the last bucket of {storage:?} must span to the top of its own dimension"
		);

		for bucket in [0u64, 1] {
			let (_, end) = PartitionId {
				kind,
				bucket,
			}
			.span();
			assert!(
				!matches!(end, Edge::Top),
				"bucket {bucket} of {storage:?} must stop at a successor, not at the ceiling"
			);
		}

		assert_eq!(
			narrow(kind, &RowKey::encoded(other, 1)),
			None,
			"a row of {other:?} names no key of {storage:?}, so reaching Top retracts nothing of it"
		);
	}
}
