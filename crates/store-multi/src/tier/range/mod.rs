// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod chunk;
mod layout;

use std::{
	borrow::Cow,
	sync::{
		Arc,
		atomic::{AtomicU64, Ordering},
	},
};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::{
	common::CommitVersion,
	default,
	interface::{catalog::storage::StorageId, store::EntryKind},
	key::{
		row::StorageRowKey,
		typed::{DenseKey, Edge},
	},
	metrics::{collect::MetricsCollector, sample::MetricsSample},
};
use reifydb_store::{
	coverage::plan::gap_guard::GapGuard,
	tier::range::{
		RangeConfig, RangeDomain, RangeMetrics, RangeShardMetrics, RangeTier, RowBytes,
		coverage_intervals::CoverageIntervals,
	},
};
use reifydb_store_commit::RangeBatch;
use reifydb_value::{byte_size::ByteSize, reifydb_assertions, util::cowvec::CowVec, value::row_number::RowNumber};
use tracing::instrument;

const ROW_BUCKET_SHIFT: u32 = 16;
const BUCKETS: u64 = 1 << (u64::BITS - ROW_BUCKET_SHIFT);

#[derive(Clone, Copy, Debug)]
pub struct MultiRangeConfig {
	pub total_bytes: Option<ByteSize>,
	pub shards: usize,
	pub gap_guard: GapGuard,
}

impl MultiRangeConfig {
	pub fn testing() -> Self {
		Self {
			total_bytes: Some(default::store::MULTI_RANGE_BUFFER_TOTAL_TESTING),
			shards: default::store::MULTI_RANGE_BUFFER_SHARDS_TESTING as usize,
			gap_guard: GapGuard::DEFAULT,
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
			coverage_intervals: CoverageIntervals::DEFAULT,
		}
	}
}
pub type ServedChunk = reifydb_store::coverage::cursor::ServedChunk<RangeBatch>;

#[derive(Clone, Copy, Debug)]
pub struct MultiDomain;

pub trait NarrowLayout: DenseKey {
	type Wide;

	fn kind(storage: StorageId) -> EntryKind;

	fn owns(kind: EntryKind) -> Option<StorageId>;

	fn narrow(kind: EntryKind, key: &EncodedKey) -> Option<Self>;

	fn widen(storage: StorageId, key: &Self) -> EncodedKey;

	fn storage_start(storage: StorageId) -> EncodedKey;

	fn storage_end(storage: StorageId) -> EncodedKey;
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

	pub fn prepare_invalidate<'a>(
		&self,
		table: EntryKind,
		keys: impl Iterator<Item = &'a EncodedKey>,
	) -> Vec<(usize, PartitionId, StorageRowKey)> {
		self.tier.place_invalidations(table, keys.filter_map(|key| narrow(table, key)))
	}

	pub fn invalidate_prepared(&self, table: EntryKind, placed: &[(usize, PartitionId, StorageRowKey)]) {
		self.tier.invalidate_placed(table, placed);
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
}

impl MetricsCollector for MultiRangeTier {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		self.tier.collect(out);
	}
}

#[cfg(test)]
mod tests;
