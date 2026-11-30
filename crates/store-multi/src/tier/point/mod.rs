// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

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
	interface::store::{EntryKind, StorageKey, storage_key},
	key::{
		any::TaggedKey,
		row::{StoragePartitionedRowKey, StorageRowKey},
		series::{StoragePartitionedSeriesKey, StorageSeriesKey},
	},
	metrics::{collect::MetricsCollector, sample::MetricsSample},
};
use reifydb_store::tier::{
	point::{PointConfig, PointDomain, PointMetrics, PointTier, pool::shard_budgets},
	range::RowBytes,
};
use reifydb_store_commit::VersionedGetResult;
use reifydb_value::{byte_size::ByteSize, reifydb_assertions, util::cowvec::CowVec};
use tracing::instrument;

#[derive(Clone, Copy, Debug)]
pub struct MultiPointConfig {
	pub total_bytes: Option<ByteSize>,
	pub shards: usize,
}

impl MultiPointConfig {
	pub fn testing() -> Self {
		Self {
			total_bytes: Some(default::store::MULTI_POINT_BUFFER_TOTAL_TESTING),
			shards: default::store::MULTI_POINT_BUFFER_SHARDS_TESTING as usize,
		}
	}
}

impl From<MultiPointConfig> for PointConfig {
	fn from(config: MultiPointConfig) -> Self {
		Self {
			shard_bytes: config
				.total_bytes
				.map(|total| ByteSize::from_bytes(total.as_bytes() / config.shards.max(1) as u64)),
			shards: config.shards,
		}
	}
}

#[derive(Clone, Debug)]
pub struct MultiPointRow {
	pub version: CommitVersion,
	pub value: Option<CowVec<u8>>,
	pub previous: Option<Box<(CommitVersion, Option<CowVec<u8>>)>>,
}

impl MultiPointRow {
	pub fn new(version: CommitVersion, value: Option<CowVec<u8>>) -> Self {
		Self {
			version,
			value,
			previous: None,
		}
	}

	pub fn at(&self, read: CommitVersion) -> Option<(CommitVersion, &Option<CowVec<u8>>)> {
		if self.version <= read {
			return Some((self.version, &self.value));
		}
		match self.previous.as_deref() {
			Some((version, value)) if *version <= read => Some((*version, value)),
			_ => None,
		}
	}

	pub fn served_previous(&self, read: CommitVersion) -> bool {
		self.version > read && self.previous.as_deref().is_some_and(|(version, _)| *version <= read)
	}
}

impl RowBytes for MultiPointRow {
	fn row_bytes(&self) -> usize {
		let current = self.value.as_ref().map_or(0, |value| value.len());
		let previous = self.previous.as_deref().map_or(0, |(_, value)| value.as_ref().map_or(0, CowVec::len));
		current + previous
	}
}

#[derive(Clone, Copy, Debug)]
pub struct MultiPointDomain;

impl PointDomain for MultiPointDomain {
	type Dimension = EntryKind;
	type Key = TaggedKey;
	type MetricBucket = ();
	type Row = MultiPointRow;

	const METRIC_BUCKETS: usize = 1;

	const SCOPE: &'static str = "multi_point";

	fn metric_bucket(_key: &Self::Key) -> Option<usize> {
		Some(0)
	}

	fn supersede(resident: &mut Self::Row, incoming: Self::Row) -> bool {
		supersede_versioned(resident, incoming)
	}

	fn metric_bucket_at(_index: usize) -> Self::MetricBucket {}

	fn metric_bucket_name(_slot: Self::MetricBucket) -> Cow<'static, str> {
		Cow::Borrowed("row")
	}
}

fn supersede_versioned(resident: &mut MultiPointRow, incoming: MultiPointRow) -> bool {
	if resident.version > incoming.version {
		return false;
	}
	resident.previous = if resident.version < incoming.version {
		Some(Box::new((resident.version, resident.value.take())))
	} else {
		None
	};
	resident.version = incoming.version;
	resident.value = incoming.value;
	true
}

#[derive(Clone, Copy, Debug)]
pub struct RowPointDomain;

impl PointDomain for RowPointDomain {
	type Dimension = EntryKind;
	type Key = StorageRowKey;
	type MetricBucket = ();
	type Row = MultiPointRow;

	const METRIC_BUCKETS: usize = 1;

	const SCOPE: &'static str = "multi_point_row";

	fn metric_bucket(_key: &StorageRowKey) -> Option<usize> {
		Some(0)
	}

	fn supersede(resident: &mut Self::Row, incoming: Self::Row) -> bool {
		supersede_versioned(resident, incoming)
	}

	fn metric_bucket_at(_index: usize) -> Self::MetricBucket {}

	fn metric_bucket_name(_slot: Self::MetricBucket) -> Cow<'static, str> {
		Cow::Borrowed("row")
	}
}

#[derive(Clone, Copy, Debug)]
pub struct PartitionedRowPointDomain;

impl PointDomain for PartitionedRowPointDomain {
	type Dimension = EntryKind;
	type Key = StoragePartitionedRowKey;
	type MetricBucket = ();
	type Row = MultiPointRow;

	const METRIC_BUCKETS: usize = 1;

	const SCOPE: &'static str = "multi_point_partitioned_row";

	fn metric_bucket(_key: &StoragePartitionedRowKey) -> Option<usize> {
		Some(0)
	}

	fn supersede(resident: &mut Self::Row, incoming: Self::Row) -> bool {
		supersede_versioned(resident, incoming)
	}

	fn metric_bucket_at(_index: usize) -> Self::MetricBucket {}

	fn metric_bucket_name(_slot: Self::MetricBucket) -> Cow<'static, str> {
		Cow::Borrowed("row")
	}
}

#[derive(Clone, Copy, Debug)]
pub struct SeriesPointDomain;

impl PointDomain for SeriesPointDomain {
	type Dimension = EntryKind;
	type Key = StorageSeriesKey;
	type MetricBucket = ();
	type Row = MultiPointRow;

	const METRIC_BUCKETS: usize = 1;

	const SCOPE: &'static str = "multi_point_series";

	fn metric_bucket(_key: &StorageSeriesKey) -> Option<usize> {
		Some(0)
	}

	fn supersede(resident: &mut Self::Row, incoming: Self::Row) -> bool {
		supersede_versioned(resident, incoming)
	}

	fn metric_bucket_at(_index: usize) -> Self::MetricBucket {}

	fn metric_bucket_name(_slot: Self::MetricBucket) -> Cow<'static, str> {
		Cow::Borrowed("row")
	}
}

#[derive(Clone, Copy, Debug)]
pub struct PartitionedSeriesPointDomain;

impl PointDomain for PartitionedSeriesPointDomain {
	type Dimension = EntryKind;
	type Key = StoragePartitionedSeriesKey;
	type MetricBucket = ();
	type Row = MultiPointRow;

	const METRIC_BUCKETS: usize = 1;

	const SCOPE: &'static str = "multi_point_partitioned_series";

	fn metric_bucket(_key: &StoragePartitionedSeriesKey) -> Option<usize> {
		Some(0)
	}

	fn supersede(resident: &mut Self::Row, incoming: Self::Row) -> bool {
		supersede_versioned(resident, incoming)
	}

	fn metric_bucket_at(_index: usize) -> Self::MetricBucket {}

	fn metric_bucket_name(_slot: Self::MetricBucket) -> Cow<'static, str> {
		Cow::Borrowed("row")
	}
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct MultiReadMetrics {
	pub hits: u64,
	pub previous_hits: u64,
	pub misses: u64,
}

#[derive(Clone, Copy, Debug)]
pub struct MultiPointShardMetrics {
	pub shard: usize,
	pub used: ByteSize,
	pub limit: ByteSize,
	pub entries: usize,
	pub counters: PointMetrics,
	pub reads: MultiReadMetrics,
}

fn accumulate_point_metrics(parts: [PointMetrics; 5]) -> PointMetrics {
	let mut total = PointMetrics::default();
	for part in parts {
		total.hits += part.hits;
		total.misses += part.misses;
		total.insertions += part.insertions;
		total.evictions += part.evictions;
	}
	total
}

#[derive(Default)]
struct ReadCounters {
	hits: AtomicU64,
	previous_hits: AtomicU64,
	misses: AtomicU64,
}

#[derive(Clone)]
pub struct MultiPointTier {
	blob: PointTier<MultiPointDomain>,
	row: PointTier<RowPointDomain>,
	partitioned: PointTier<PartitionedRowPointDomain>,
	series: PointTier<SeriesPointDomain>,
	partitioned_series: PointTier<PartitionedSeriesPointDomain>,
	reads: Arc<[ReadCounters]>,
}

impl MultiPointTier {
	pub fn new(config: MultiPointConfig) -> Option<Self> {
		let point: PointConfig = config.into();
		let budgets = shard_budgets(point)?;
		let shards = config.shards.max(1);
		Some(Self {
			blob: PointTier::sharing(point, &budgets)?,
			row: PointTier::sharing(point, &budgets)?,
			partitioned: PointTier::sharing(point, &budgets)?,
			series: PointTier::sharing(point, &budgets)?,
			partitioned_series: PointTier::sharing(point, &budgets)?,
			reads: (0..shards).map(|_| ReadCounters::default()).collect(),
		})
	}

	pub fn get(
		&self,
		table: EntryKind,
		storage_key: Option<StorageKey>,
		key: &EncodedKey,
		version: CommitVersion,
	) -> VersionedGetResult {
		let (shard, found) = match storage_key {
			Some(
				StorageKey::Table(row)
				| StorageKey::RingBuffer(row)
				| StorageKey::Queue(row)
				| StorageKey::View(row),
			) => (self.row.shard_index(table, &row), self.row.get(table, &row)),
			Some(
				StorageKey::PartitionedTable(row)
				| StorageKey::PartitionedRingBuffer(row)
				| StorageKey::PartitionedQueue(row)
				| StorageKey::PartitionedView(row),
			) => (self.partitioned.shard_index(table, &row), self.partitioned.get(table, &row)),
			Some(StorageKey::Series(row) | StorageKey::SeriesView(row)) => {
				(self.series.shard_index(table, &row), self.series.get(table, &row))
			}
			Some(StorageKey::PartitionedSeries(row) | StorageKey::PartitionedSeriesView(row)) => (
				self.partitioned_series.shard_index(table, &row),
				self.partitioned_series.get(table, &row),
			),
			None => {
				let blob = TaggedKey::decode(key).expect(
					"every key reaching the point tier came from encode and must decode back",
				);
				(self.blob.shard_index(table, &blob), self.blob.get(table, &blob))
			}
		};
		self.resolve(shard, found, version)
	}

	fn resolve(&self, shard: usize, found: Option<MultiPointRow>, version: CommitVersion) -> VersionedGetResult {
		let counters = &self.reads[shard];
		let Some(row) = found else {
			counters.misses.fetch_add(1, Ordering::Relaxed);
			return VersionedGetResult::NotFound;
		};
		let previous = row.served_previous(version);
		let Some((served, value)) = row.at(version) else {
			counters.misses.fetch_add(1, Ordering::Relaxed);
			return VersionedGetResult::NotFound;
		};
		let counter = if previous {
			&counters.previous_hits
		} else {
			&counters.hits
		};
		counter.fetch_add(1, Ordering::Relaxed);
		match value {
			Some(value) => VersionedGetResult::Value {
				value: value.clone(),
				version: served,
			},
			None => VersionedGetResult::Tombstone,
		}
	}

	#[instrument(name = "store::multi::point::insert", level = "trace", skip_all)]
	pub fn insert(&self, table: EntryKind, rows: Vec<(EncodedKey, CommitVersion, Option<CowVec<u8>>)>) {
		let mut rowed = Vec::new();
		let mut partitioned = Vec::new();
		let mut series = Vec::new();
		let mut partitioned_series = Vec::new();
		let mut blobs = Vec::new();
		for (key, version, value) in rows {
			let entry = MultiPointRow::new(version, value);
			match storage_key(&key).1 {
				Some(
					StorageKey::Table(row)
					| StorageKey::RingBuffer(row)
					| StorageKey::Queue(row)
					| StorageKey::View(row),
				) => rowed.push((row, entry)),
				Some(
					StorageKey::PartitionedTable(row)
					| StorageKey::PartitionedRingBuffer(row)
					| StorageKey::PartitionedQueue(row)
					| StorageKey::PartitionedView(row),
				) => partitioned.push((row, entry)),
				Some(StorageKey::Series(row) | StorageKey::SeriesView(row)) => {
					series.push((row, entry))
				}
				Some(StorageKey::PartitionedSeries(row) | StorageKey::PartitionedSeriesView(row)) => {
					partitioned_series.push((row, entry))
				}
				None => blobs.push((
					TaggedKey::decode(&key).expect(
						"every key reaching the point tier came from encode and must decode back",
					),
					entry,
				)),
			}
		}
		self.row.overwrite(table, rowed);
		self.partitioned.overwrite(table, partitioned);
		self.series.overwrite(table, series);
		self.partitioned_series.overwrite(table, partitioned_series);
		self.blob.overwrite(table, blobs);
	}

	pub fn invalidate(&self, table: EntryKind, keys: &[EncodedKey]) {
		let mut rowed = Vec::new();
		let mut partitioned = Vec::new();
		let mut series = Vec::new();
		let mut partitioned_series = Vec::new();
		let mut blobs = Vec::new();
		for key in keys {
			match storage_key(key).1 {
				Some(
					StorageKey::Table(row)
					| StorageKey::RingBuffer(row)
					| StorageKey::Queue(row)
					| StorageKey::View(row),
				) => rowed.push(row),
				Some(
					StorageKey::PartitionedTable(row)
					| StorageKey::PartitionedRingBuffer(row)
					| StorageKey::PartitionedQueue(row)
					| StorageKey::PartitionedView(row),
				) => partitioned.push(row),
				Some(StorageKey::Series(row) | StorageKey::SeriesView(row)) => series.push(row),
				Some(StorageKey::PartitionedSeries(row) | StorageKey::PartitionedSeriesView(row)) => {
					partitioned_series.push(row)
				}
				None => blobs.push(TaggedKey::decode(key).expect(
					"every key reaching the point tier came from encode and must decode back",
				)),
			}
		}
		self.row.invalidate(table, &rowed);
		self.partitioned.invalidate(table, &partitioned);
		self.series.invalidate(table, &series);
		self.partitioned_series.invalidate(table, &partitioned_series);
		self.blob.invalidate(table, &blobs);
	}

	pub fn read_metrics(&self) -> Vec<MultiReadMetrics> {
		self.reads
			.iter()
			.map(|counters| MultiReadMetrics {
				hits: counters.hits.load(Ordering::Relaxed),
				previous_hits: counters.previous_hits.load(Ordering::Relaxed),
				misses: counters.misses.load(Ordering::Relaxed),
			})
			.collect()
	}

	pub fn shard_metrics(&self) -> Vec<MultiPointShardMetrics> {
		let blob = self.blob.shard_metrics();
		let row = self.row.shard_metrics();
		let partitioned = self.partitioned.shard_metrics();
		let series = self.series.shard_metrics();
		let partitioned_series = self.partitioned_series.shard_metrics();
		let reads = self.read_metrics();
		reifydb_assertions! {
			assert_eq!(
				blob.len(),
				reads.len(),
				"every shard must report both sources, or a shard past the shortest reports zero forever"
			);
			assert_eq!(
				blob.len(),
				row.len(),
				"every shape must share a shard count, or a shard index names a different budget in each"
			);
			assert_eq!(blob.len(), partitioned.len(), "every shape must share a shard count");
			assert_eq!(blob.len(), series.len(), "every shape must share a shard count");
			assert_eq!(blob.len(), partitioned_series.len(), "every shape must share a shard count");
		}
		blob.into_iter()
			.zip(row)
			.zip(partitioned)
			.zip(series)
			.zip(partitioned_series)
			.zip(reads)
			.map(|(((((blob, row), partitioned), series), partitioned_series), reads)| {
				MultiPointShardMetrics {
					shard: blob.shard,
					used: blob.used,
					limit: blob.limit,
					entries: blob.entries
						+ row.entries + partitioned.entries + series.entries
						+ partitioned_series.entries,
					counters: accumulate_point_metrics([
						blob.counters,
						row.counters,
						partitioned.counters,
						series.counters,
						partitioned_series.counters,
					]),
					reads,
				}
			})
			.collect()
	}
}

impl MetricsCollector for MultiPointTier {
	fn collect(&self, out: &mut Vec<MetricsSample>) {
		self.blob.collect(out);
		self.row.collect(out);
		self.partitioned.collect(out);
		self.series.collect(out);
		self.partitioned_series.collect(out);
	}
}

#[cfg(test)]
mod tests;
