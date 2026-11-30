// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	borrow::Cow,
	ops::Bound::{self, Included},
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	common::CommitVersion,
	default,
	interface::{
		catalog::storage::StorageId,
		store::{EntryKind, EntryLayout},
	},
	key::{
		row::{PartitionedRowKey, RowKey, StoragePartitionedRowKey, StorageRowKey},
		series::{
			PartitionedSeriesRowKey, PartitionedSeriesRowKeyRange, SeriesRowKey, SeriesRowKeyRange,
			StoragePartitionedSeriesKey, StorageSeriesKey,
		},
		typed::{BoundedKey, DenseKey, Edge, range::KeyRange},
	},
	metrics::{collect::MetricsCollector, sample::MetricsSample},
};
use reifydb_store::{
	coverage::{
		cursor::{Cursor, ServedChunk as TierChunk},
		interval::Interval,
		plan::{DEFAULT_GAP_GUARD, Segment},
	},
	tier::range::{
		DEFAULT_COVERAGE_INTERVALS, Materialize, RangeConfig, RangeDomain, RangeMetrics, RangeRows,
		RangeShardMetrics, RangeTier, RowBytes,
	},
};
use reifydb_store_commit::{MultiVersionScope, RangeBatch, RangeCursor, RawEntry};
use reifydb_value::{byte_size::ByteSize, reifydb_assertions, util::cowvec::CowVec, value::row_number::RowNumber};
use tracing::instrument;

#[derive(Clone, Copy, Debug)]
pub struct MultiRangeConfig {
	pub total_bytes: Option<ByteSize>,
	pub shards: usize,
	pub gap_guard: usize,
}

impl MultiRangeConfig {
	pub fn testing() -> Self {
		Self {
			total_bytes: Some(default::store::MULTI_RANGE_BUFFER_TOTAL_TESTING),
			shards: default::store::MULTI_RANGE_BUFFER_SHARDS_TESTING as usize,
			gap_guard: DEFAULT_GAP_GUARD,
		}
	}
}

impl From<MultiRangeConfig> for RangeConfig {
	fn from(config: MultiRangeConfig) -> Self {
		Self {
			shard_bytes: config
				.total_bytes
				.map(|total| ByteSize::from_bytes(total.as_bytes() / config.shards.max(1) as u64)),
			shards: config.shards,
			gap_guard: config.gap_guard,
			coverage_bytes: None,
			coverage_intervals: DEFAULT_COVERAGE_INTERVALS,
		}
	}
}
pub type ServedChunk = reifydb_store::coverage::cursor::ServedChunk<RangeBatch>;

const ROW_BUCKET_SHIFT: u32 = 16;
const BUCKETS: u64 = 1 << (u64::BITS - ROW_BUCKET_SHIFT);

#[derive(Clone, Copy, Debug)]
pub struct MultiDomain;

pub trait NarrowLayout: DenseKey + Copy {
	type Wide;

	fn kind(storage: StorageId) -> EntryKind;

	fn owns(kind: EntryKind) -> Option<StorageId>;

	fn narrow(kind: EntryKind, key: &EncodedKey) -> Option<Self>;

	fn widen(storage: StorageId, key: &Self) -> EncodedKey;

	fn storage_start(storage: StorageId) -> EncodedKey;

	fn storage_end(storage: StorageId) -> EncodedKey;
}

impl NarrowLayout for StorageRowKey {
	type Wide = RowKey;

	fn kind(storage: StorageId) -> EntryKind {
		EntryKind::Source(storage, EntryLayout::Row)
	}

	fn owns(kind: EntryKind) -> Option<StorageId> {
		match kind {
			EntryKind::Source(storage, EntryLayout::Row) => Some(storage),
			_ => None,
		}
	}

	fn narrow(kind: EntryKind, key: &EncodedKey) -> Option<Self> {
		let storage = Self::owns(kind)?;
		let row = RowKey::decode(key)?;
		(row.storage == storage).then(|| StorageRowKey::from(row))
	}

	fn widen(storage: StorageId, key: &Self) -> EncodedKey {
		RowKey::encoded(storage, key.row())
	}

	fn storage_start(storage: StorageId) -> EncodedKey {
		RowKey::storage_start(storage)
	}

	fn storage_end(storage: StorageId) -> EncodedKey {
		RowKey::storage_end(storage)
	}
}

impl NarrowLayout for StoragePartitionedRowKey {
	type Wide = PartitionedRowKey;

	fn kind(storage: StorageId) -> EntryKind {
		EntryKind::PartitionedSource(storage, EntryLayout::Row)
	}

	fn owns(kind: EntryKind) -> Option<StorageId> {
		match kind {
			EntryKind::PartitionedSource(storage, EntryLayout::Row) => Some(storage),
			_ => None,
		}
	}

	fn narrow(kind: EntryKind, key: &EncodedKey) -> Option<Self> {
		let storage = Self::owns(kind)?;
		let row = PartitionedRowKey::decode(key)?;
		(row.storage == storage).then(|| StoragePartitionedRowKey::from(row))
	}

	fn widen(storage: StorageId, key: &Self) -> EncodedKey {
		PartitionedRowKey::encoded(storage, key.partition(), key.row())
	}

	fn storage_start(storage: StorageId) -> EncodedKey {
		PartitionedRowKey::storage_start(storage)
	}

	fn storage_end(storage: StorageId) -> EncodedKey {
		PartitionedRowKey::storage_end(storage)
	}
}

impl NarrowLayout for StorageSeriesKey {
	type Wide = SeriesRowKey;

	fn kind(storage: StorageId) -> EntryKind {
		EntryKind::Source(storage, EntryLayout::Series)
	}

	fn owns(kind: EntryKind) -> Option<StorageId> {
		match kind {
			EntryKind::Source(storage, EntryLayout::Series) => Some(storage),
			_ => None,
		}
	}

	fn narrow(kind: EntryKind, key: &EncodedKey) -> Option<Self> {
		let storage = Self::owns(kind)?;
		let row = SeriesRowKey::decode(key)?;
		(row.storage == storage).then(|| StorageSeriesKey::from(row))
	}

	fn widen(storage: StorageId, key: &Self) -> EncodedKey {
		key.with_storage(storage).encode()
	}

	fn storage_start(storage: StorageId) -> EncodedKey {
		SeriesRowKeyRange::storage_start(storage)
	}

	fn storage_end(storage: StorageId) -> EncodedKey {
		SeriesRowKeyRange::storage_end(storage)
	}
}

impl NarrowLayout for StoragePartitionedSeriesKey {
	type Wide = PartitionedSeriesRowKey;

	fn kind(storage: StorageId) -> EntryKind {
		EntryKind::PartitionedSource(storage, EntryLayout::Series)
	}

	fn owns(kind: EntryKind) -> Option<StorageId> {
		match kind {
			EntryKind::PartitionedSource(storage, EntryLayout::Series) => Some(storage),
			_ => None,
		}
	}

	fn narrow(kind: EntryKind, key: &EncodedKey) -> Option<Self> {
		let storage = Self::owns(kind)?;
		let row = PartitionedSeriesRowKey::decode(key)?;
		(row.storage == storage).then(|| StoragePartitionedSeriesKey::from(row))
	}

	fn widen(storage: StorageId, key: &Self) -> EncodedKey {
		key.with_storage(storage).encode()
	}

	fn storage_start(storage: StorageId) -> EncodedKey {
		PartitionedSeriesRowKeyRange::storage_start(storage)
	}

	fn storage_end(storage: StorageId) -> EncodedKey {
		PartitionedSeriesRowKeyRange::storage_end(storage)
	}
}

pub fn resume_after<L: NarrowLayout>(kind: EntryKind, last: &EncodedKey) -> Option<EncodedKey> {
	let storage = L::owns(kind)?;
	let next = L::narrow(kind, last)?.successor()?;
	Some(L::widen(storage, &next))
}

pub fn narrow_bound_of<L: NarrowLayout>(kind: EntryKind, bytes: &[u8]) -> Option<Edge<L>> {
	let storage = L::owns(kind)?;
	if bytes == L::storage_start(storage).as_slice() {
		return Some(Edge::Bottom);
	}
	if bytes >= L::storage_end(storage).as_slice() {
		return Some(Edge::Top);
	}
	L::narrow(kind, &EncodedKey::new(bytes)).map(Edge::Key)
}

pub fn narrow(kind: EntryKind, key: &EncodedKey) -> Option<StorageRowKey> {
	StorageRowKey::narrow(kind, key)
}

pub fn narrow_bound(kind: EntryKind, bytes: &[u8]) -> Option<Edge<StorageRowKey>> {
	narrow_bound_of::<StorageRowKey>(kind, bytes)
}

fn stops_in_band(kind: EntryKind, bytes: &[u8]) -> bool {
	StorageRowKey::owns(kind).is_some_and(|storage| bytes <= StorageRowKey::storage_end(storage).as_slice())
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct PartitionId {
	pub kind: EntryKind,
	pub bucket: u64,
}

impl PartitionId {
	pub fn of(dimension: EntryKind, key: &StorageRowKey) -> Self {
		Self {
			kind: dimension,
			bucket: bucket_of(key),
		}
	}

	fn storage(&self) -> StorageId {
		match self.kind {
			EntryKind::Source(storage, _) => storage,
			_ => panic!("a range partition outside a source entry kind names no row band"),
		}
	}

	pub fn span(&self) -> (Edge<StorageRowKey>, Edge<StorageRowKey>) {
		let start = Edge::Key(bucket_start(self.bucket));
		let end = match self.bucket + 1 {
			next if next < BUCKETS => Edge::Key(bucket_start(next)),
			_ => Edge::Top,
		};
		(start, end)
	}
}

fn bucket_of(key: &StorageRowKey) -> u64 {
	!key.row().0 >> ROW_BUCKET_SHIFT
}

fn bucket_start(bucket: u64) -> StorageRowKey {
	StorageRowKey::new(RowNumber(!(bucket << ROW_BUCKET_SHIFT)))
}

#[derive(Clone, Debug)]
pub struct MultiRow {
	pub version: CommitVersion,
	pub value: Option<CowVec<u8>>,
}

impl RowBytes for MultiRow {
	fn row_bytes(&self) -> usize {
		self.value.as_ref().map_or(0, |value| value.len())
	}
}

impl RangeDomain for MultiDomain {
	type Dimension = EntryKind;
	type Partition = PartitionId;
	type Key = StorageRowKey;
	type MetricBucket = ();
	type Row = MultiRow;

	const METRIC_BUCKETS: usize = 1;

	const SCOPE: &'static str = "multi_range";

	const GAP_SCOPE: &'static str = "multi_range::gaps";

	fn just_past(key: &Self::Key) -> Edge<Self::Key> {
		Edge::just_past(key)
	}

	fn partition(dimension: Self::Dimension, key: &Self::Key) -> Self::Partition {
		PartitionId::of(dimension, key)
	}

	fn dimension(partition: &Self::Partition) -> Self::Dimension {
		partition.kind
	}

	fn span(partition: &Self::Partition) -> (Edge<Self::Key>, Edge<Self::Key>) {
		partition.span()
	}

	fn head_band(dimension: Self::Dimension) -> Option<(Edge<Self::Key>, Edge<Self::Key>)> {
		StorageRowKey::owns(dimension).map(|_| (Edge::Bottom, Edge::Top))
	}

	fn caches_ranges(partition: &Self::Partition) -> bool {
		StorageRowKey::owns(partition.kind).is_some() && partition.kind.caches_ranges()
	}

	fn supersedes(resident: &Self::Row, incoming: &Self::Row) -> bool {
		incoming.version >= resident.version
	}

	fn admits_unproven_writes() -> bool {
		true
	}

	fn metric_bucket(_partition: &Self::Partition) -> usize {
		0
	}

	fn metric_bucket_at(_index: usize) -> Self::MetricBucket {}

	fn metric_bucket_name(_slot: Self::MetricBucket) -> Cow<'static, str> {
		Cow::Borrowed("row")
	}
}

#[derive(Clone, Copy, Debug)]
pub struct MultiRangeShardMetrics {
	pub shard: usize,
	pub used: ByteSize,
	pub limit: ByteSize,
	pub partitions: usize,
	pub entries: usize,
	pub complete_partitions: usize,
	pub counters: RangeMetrics,
	pub serve: MultiServeMetrics,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MultiServeMetrics {
	pub served: u64,
	pub rows: u64,
	pub head_advances: u64,
}

#[derive(Default)]
struct ServeCounters {
	served: AtomicU64,
	rows: AtomicU64,
	head_advances: AtomicU64,
}

#[derive(Clone)]
pub struct MultiRangeTier {
	tier: RangeTier<MultiDomain>,
	serves: Arc<[ServeCounters]>,
}

impl MultiRangeTier {
	pub fn new(config: MultiRangeConfig) -> Option<Self> {
		let tier = RangeTier::new(config.into())?;
		let shards = config.shards.max(1);
		Some(Self {
			tier,
			serves: (0..shards).map(|_| ServeCounters::default()).collect(),
		})
	}

	pub fn serve_metrics(&self) -> Vec<MultiServeMetrics> {
		self.serves
			.iter()
			.map(|counters| MultiServeMetrics {
				served: counters.served.load(Ordering::Relaxed),
				rows: counters.rows.load(Ordering::Relaxed),
				head_advances: counters.head_advances.load(Ordering::Relaxed),
			})
			.collect()
	}

	pub fn complete_partitions(&self) -> Vec<usize> {
		self.tier.complete_partitions()
	}

	pub fn head_token(&self) -> u64 {
		self.tier.head_token()
	}

	pub fn retractions(&self) -> u64 {
		self.tier.retractions()
	}

	#[instrument(name = "store::multi::range::insert", level = "trace", skip_all, fields(table = ?table, version = version.0))]
	pub fn insert(&self, table: EntryKind, key: EncodedKey, version: CommitVersion, value: Option<CowVec<u8>>) {
		let Some(key) = narrow(table, &key) else {
			return;
		};
		self.tier.insert(
			table,
			key,
			MultiRow {
				version,
				value,
			},
		);
	}

	pub fn invalidate(&self, table: EntryKind, key: &EncodedKey) {
		let Some(key) = narrow(table, key) else {
			return;
		};
		self.tier.invalidate(table, &key);
	}

	pub fn relieve(&self) {
		self.tier.relieve();
	}

	pub fn shard_metrics(&self) -> Vec<RangeShardMetrics> {
		self.tier.shard_metrics()
	}

	pub fn full_shard_metrics(&self) -> Vec<MultiRangeShardMetrics> {
		let shards = self.tier.shard_metrics();
		let serves = self.serve_metrics();
		let complete = self.complete_partitions();
		reifydb_assertions! {
			assert_eq!(
				(shards.len(), shards.len()),
				(serves.len(), complete.len()),
				"every shard must report all three sources, or a shard past the shortest reports zero forever"
			);
		}
		shards.into_iter()
			.zip(serves)
			.zip(complete)
			.map(|((shard, serve), complete_partitions)| MultiRangeShardMetrics {
				shard: shard.shard,
				used: shard.used,
				limit: shard.limit,
				partitions: shard.partitions,
				entries: shard.entries,
				complete_partitions,
				counters: shard.counters,
				serve,
			})
			.collect()
	}

	pub fn materialize_scanned_chunk(
		&self,
		table: EntryKind,
		lo: &EncodedKey,
		through: &EncodedKey,
		entries: &[RawEntry],
		head_token: u64,
		retractions: u64,
	) -> bool {
		if !table.caches_ranges() {
			return false;
		}
		let (Some(lo), Some(through)) =
			(narrow_bound(table, lo.as_slice()), narrow_bound(table, through.as_slice()))
		else {
			return false;
		};
		let rows: RangeRows<MultiDomain> = entries
			.iter()
			.filter_map(|entry| {
				narrow(table, &entry.key).map(|key| {
					(
						key,
						MultiRow {
							version: entry.version,
							value: entry.value.clone(),
						},
					)
				})
			})
			.collect();
		let proven = just_past(&through);
		self.tier.raise_head(table, &lo, &proven, rows.first().map(|(key, _)| key), head_token);
		let Some(start) = anchor(table, &lo, &rows) else {
			return false;
		};
		if !proven.covers(&start) {
			return false;
		}
		let Some(scan) = self.tier.plan_scan(table, &KeyRange::new(Included(start), bound(&through))) else {
			return false;
		};
		if self.tier.retractions() != retractions {
			return false;
		}
		let span = Interval::new(Edge::Key(start), proven);
		matches!(self.tier.materialize(&scan, &span, &rows), Materialize::Materialized)
	}

	#[allow(clippy::too_many_arguments)]
	pub fn serve_persistent_chunk(
		&self,
		table: EntryKind,
		cursor: &mut RangeCursor,
		start: &[u8],
		end: &[u8],
		scope: MultiVersionScope,
		batch_size: usize,
		descending: bool,
	) -> ServedChunk {
		if descending || !table.caches_ranges() {
			return ServedChunk::Gap;
		}
		let (Some(range_lo), Some(range_hi)) = (narrow_bound(table, start), narrow_bound(table, end)) else {
			return ServedChunk::Gap;
		};
		let hi = just_past(&range_hi);
		if hi <= range_lo {
			return ServedChunk::Gap;
		}
		let lo = match cursor.last_key() {
			Some(last) if last.as_slice() >= start => match narrow(table, last) {
				Some(last) => match last.successor() {
					Some(next) => Edge::Key(next),
					None => return ServedChunk::Gap,
				},
				None => return ServedChunk::Gap,
			},
			_ => range_lo,
		};
		if hi <= lo {
			return ServedChunk::Gap;
		}
		let Some(low) = lo.lowest() else {
			return ServedChunk::Gap;
		};

		let Some(scan) = self.tier.plan_scan(table, &KeyRange::new(Included(low), bound(&range_hi))) else {
			return self.chunk_proven_empty(table, &lo, &range_hi, cursor);
		};
		let Some(Segment::Resident(segment)) = scan.segments().first() else {
			return self.chunk_proven_empty(table, &lo, &range_hi, cursor);
		};
		let Some(at) = segment.start.anchor() else {
			return ServedChunk::Gap;
		};
		let partition = PartitionId::of(table, &at);
		let counters = &self.serves[self.tier.shard_index(&partition)];
		if scan.advanced() {
			counters.head_advances.fetch_add(1, Ordering::Relaxed);
		}

		let storage = partition.storage();
		let mut served = Cursor::<(), StorageRowKey>::new();
		let TierChunk::Served(rows) = self.tier.serve(&scan, segment, &mut served, batch_size) else {
			return ServedChunk::Gap;
		};
		let out: Vec<RawEntry> = rows
			.into_iter()
			.filter(|(_, row)| scope.contains(row.version))
			.map(|(key, row)| RawEntry {
				key: StorageRowKey::widen(storage, &key),
				version: row.version,
				value: row.value,
			})
			.collect();

		let exhausted = served.is_exhausted() && stops_in_band(table, end) && segment.end >= hi;
		if !exhausted && out.is_empty() {
			return ServedChunk::Gap;
		}
		counters.served.fetch_add(1, Ordering::Relaxed);
		counters.rows.fetch_add(out.len() as u64, Ordering::Relaxed);
		served_chunk(out, cursor, exhausted)
	}

	fn chunk_proven_empty(
		&self,
		table: EntryKind,
		lo: &Edge<StorageRowKey>,
		range_hi: &Edge<StorageRowKey>,
		cursor: &mut RangeCursor,
	) -> ServedChunk {
		if self.tier.head_proves_empty(table, lo, range_hi) {
			return served_chunk(Vec::new(), cursor, true);
		}
		ServedChunk::Gap
	}
}

fn just_past(end: &Edge<StorageRowKey>) -> Edge<StorageRowKey> {
	match end {
		Edge::Key(key) => Edge::just_past(key),
		other => other.clone(),
	}
}

fn bound(end: &Edge<StorageRowKey>) -> Bound<StorageRowKey> {
	match end {
		Edge::Bottom => Bound::Excluded(StorageRowKey::low()),
		Edge::Key(key) | Edge::AfterKey(key) => Included(*key),
		Edge::Top => Bound::Unbounded,
	}
}

fn anchor(table: EntryKind, lo: &Edge<StorageRowKey>, rows: &RangeRows<MultiDomain>) -> Option<StorageRowKey> {
	match lo {
		Edge::Bottom => {
			let (first, _) = rows.first()?;
			MultiDomain::span(&PartitionId::of(table, first)).0.lowest()
		}
		Edge::Key(key) => Some(*key),
		Edge::AfterKey(_) | Edge::Top => None,
	}
}

fn served_chunk(out: Vec<RawEntry>, cursor: &mut RangeCursor, exhausted: bool) -> ServedChunk {
	reifydb_assertions! {
		assert!(
			exhausted || !out.is_empty(),
			"a chunk that reports more must carry an entry, otherwise last_key never advances and the store's scan loop, which now ends only when every tier cursor is exhausted, spins forever"
		);
	}
	if let Some(last) = out.last() {
		cursor.advance(last.key.clone());
	}
	if exhausted {
		cursor.finish();
	}
	ServedChunk::Served(RangeBatch {
		entries: out,
		has_more: !exhausted,
	})
}

impl MetricsCollector for MultiRangeTier {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		self.tier.collect(out);
	}
}

#[cfg(test)]
mod tests;
