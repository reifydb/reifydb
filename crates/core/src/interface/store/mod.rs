// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod cursor;

use std::num::NonZeroU64;

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::bytes::EncodedBytes,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_value::{error::ValueError, util::cowvec::CowVec};
use reifydb_wal::lsn::Lsn;

use crate::{
	common::CommitVersion,
	delta::Delta,
	interface::catalog::{id::durability::Durability, storage::StorageId},
	key::{
		KeyRangeCodec,
		any::TaggedKey,
		row::{
			RowKey, RowKeyRange, StorageRowKey,
			partitioned::{PartitionedRowKey, PartitionedRowKeyRange, StoragePartitionedRowKey},
			sorted::{PartitionedSortedViewRowKey, SortedViewRowKey},
		},
		series::{
			SeriesRowKey, SeriesRowKeyRange, StorageSeriesKey,
			partitioned::{
				PartitionedSeriesRowKey, PartitionedSeriesRowKeyRange, StoragePartitionedSeriesKey,
			},
		},
		tag::KeyTag,
		typed::BoundedKey,
	},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum Tier {
	Buffer,
	Persistent,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntryLayout {
	Row,
	Series,
	SortedView,
}

impl EntryLayout {
	pub fn type_tag(&self) -> u8 {
		match self {
			EntryLayout::Row => 1,
			EntryLayout::Series => 2,
			EntryLayout::SortedView => 3,
		}
	}

	pub fn from_type_tag(tag: u8) -> Option<Self> {
		match tag {
			1 => Some(EntryLayout::Row),
			2 => Some(EntryLayout::Series),
			3 => Some(EntryLayout::SortedView),
			_ => None,
		}
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub enum EntryKind {
	Multi,

	Source(StorageId, EntryLayout),

	PartitionedSource(StorageId, EntryLayout),
}

impl EntryKind {
	pub fn caches_ranges(&self) -> bool {
		matches!(self, Self::Source(_, EntryLayout::Row | EntryLayout::Series))
	}

	pub fn durability(&self) -> Durability {
		match self {
			EntryKind::Source(storage, _) | EntryKind::PartitionedSource(storage, _) => {
				storage.durability()
			}
			EntryKind::Multi => Durability::Persistent,
		}
	}
}

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub enum StorageKey {
	Table(StorageRowKey),
	RingBuffer(StorageRowKey),
	Queue(StorageRowKey),
	View(StorageRowKey),

	PartitionedTable(StoragePartitionedRowKey),
	PartitionedRingBuffer(StoragePartitionedRowKey),
	PartitionedQueue(StoragePartitionedRowKey),
	PartitionedView(StoragePartitionedRowKey),

	Series(StorageSeriesKey),
	SeriesView(StorageSeriesKey),

	PartitionedSeries(StoragePartitionedSeriesKey),
	PartitionedSeriesView(StoragePartitionedSeriesKey),
}

fn row_storage_key(storage: StorageId, row: StorageRowKey) -> Option<StorageKey> {
	match storage {
		StorageId::Table(_) => Some(StorageKey::Table(row)),
		StorageId::RingBuffer(_) => Some(StorageKey::RingBuffer(row)),
		StorageId::Queue(_) => Some(StorageKey::Queue(row)),
		StorageId::View(_) => Some(StorageKey::View(row)),
		StorageId::Series(_) => None,
	}
}

fn partitioned_row_storage_key(storage: StorageId, row: StoragePartitionedRowKey) -> Option<StorageKey> {
	match storage {
		StorageId::Table(_) => Some(StorageKey::PartitionedTable(row)),
		StorageId::RingBuffer(_) => Some(StorageKey::PartitionedRingBuffer(row)),
		StorageId::Queue(_) => Some(StorageKey::PartitionedQueue(row)),
		StorageId::View(_) => Some(StorageKey::PartitionedView(row)),
		StorageId::Series(_) => None,
	}
}

fn series_storage_key(storage: StorageId, series: StorageSeriesKey) -> Option<StorageKey> {
	match storage {
		StorageId::Series(_) => Some(StorageKey::Series(series)),
		StorageId::View(_) => Some(StorageKey::SeriesView(series)),
		StorageId::Table(_) | StorageId::RingBuffer(_) | StorageId::Queue(_) => None,
	}
}

fn partitioned_series_storage_key(storage: StorageId, series: StoragePartitionedSeriesKey) -> Option<StorageKey> {
	match storage {
		StorageId::Series(_) => Some(StorageKey::PartitionedSeries(series)),
		StorageId::View(_) => Some(StorageKey::PartitionedSeriesView(series)),
		StorageId::Table(_) | StorageId::RingBuffer(_) | StorageId::Queue(_) => None,
	}
}

fn source_entry(storage: StorageId, layout: EntryLayout, key: Option<StorageKey>) -> (EntryKind, Option<StorageKey>) {
	match key {
		Some(key) => (EntryKind::Source(storage, layout), Some(key)),
		None => (EntryKind::Multi, None),
	}
}

fn partitioned_source_entry(
	storage: StorageId,
	layout: EntryLayout,
	key: Option<StorageKey>,
) -> (EntryKind, Option<StorageKey>) {
	match key {
		Some(key) => (EntryKind::PartitionedSource(storage, layout), Some(key)),
		None => (EntryKind::Multi, None),
	}
}

pub fn storage_key(key: &EncodedKey) -> (EntryKind, Option<StorageKey>) {
	match KeyTag::of(key) {
		Some(KeyTag::Row) => match RowKey::decode(key) {
			Some(row_key) => source_entry(
				row_key.storage,
				EntryLayout::Row,
				row_storage_key(row_key.storage, StorageRowKey::new(row_key.row)),
			),
			None => (EntryKind::Multi, None),
		},
		Some(KeyTag::SeriesRow) => match SeriesRowKey::decode(key) {
			Some(series_key) => source_entry(
				series_key.storage,
				EntryLayout::Series,
				series_storage_key(series_key.storage, StorageSeriesKey::from(series_key)),
			),
			None => (EntryKind::Multi, None),
		},
		Some(KeyTag::PartitionedRow) => match PartitionedRowKey::decode(key) {
			Some(partitioned_key) => partitioned_source_entry(
				partitioned_key.storage,
				EntryLayout::Row,
				partitioned_row_storage_key(
					partitioned_key.storage,
					StoragePartitionedRowKey::new(partitioned_key.partition, partitioned_key.row),
				),
			),
			None => (EntryKind::Multi, None),
		},
		Some(KeyTag::PartitionedSeriesRow) => match PartitionedSeriesRowKey::decode(key) {
			Some(partitioned_key) => partitioned_source_entry(
				partitioned_key.storage,
				EntryLayout::Series,
				partitioned_series_storage_key(
					partitioned_key.storage,
					StoragePartitionedSeriesKey::from(partitioned_key),
				),
			),
			None => (EntryKind::Multi, None),
		},
		Some(KeyTag::SortedViewRow) => match SortedViewRowKey::storage_of(key) {
			Some(storage) => (EntryKind::Source(storage, EntryLayout::SortedView), None),
			None => (EntryKind::Multi, None),
		},
		Some(KeyTag::PartitionedSortedViewRow) => match PartitionedSortedViewRowKey::storage_of(key) {
			Some(storage) => (EntryKind::PartitionedSource(storage, EntryLayout::SortedView), None),
			None => (EntryKind::Multi, None),
		},
		_ => (EntryKind::Multi, None),
	}
}

pub fn storage_key_of(key: &TaggedKey) -> (EntryKind, Option<StorageKey>) {
	match key {
		TaggedKey::Row(row_key) => source_entry(
			row_key.storage,
			EntryLayout::Row,
			row_storage_key(row_key.storage, StorageRowKey::new(row_key.row)),
		),
		TaggedKey::SeriesRow(series_key) => source_entry(
			series_key.storage,
			EntryLayout::Series,
			series_storage_key(series_key.storage, StorageSeriesKey::from(series_key.clone())),
		),
		TaggedKey::PartitionedRow(partitioned_key) => partitioned_source_entry(
			partitioned_key.storage,
			EntryLayout::Row,
			partitioned_row_storage_key(
				partitioned_key.storage,
				StoragePartitionedRowKey::new(partitioned_key.partition.clone(), partitioned_key.row),
			),
		),
		TaggedKey::PartitionedSeriesRow(partitioned_key) => partitioned_source_entry(
			partitioned_key.storage,
			EntryLayout::Series,
			partitioned_series_storage_key(
				partitioned_key.storage,
				StoragePartitionedSeriesKey::from(partitioned_key.clone()),
			),
		),
		TaggedKey::SortedViewRow(sorted) => (EntryKind::Source(sorted.storage, EntryLayout::SortedView), None),
		TaggedKey::PartitionedSortedViewRow(sorted) => {
			(EntryKind::PartitionedSource(sorted.storage, EntryLayout::SortedView), None)
		}
		_ => (EntryKind::Multi, None),
	}
}

pub fn classify_key_of(key: &TaggedKey) -> EntryKind {
	storage_key_of(key).0
}

pub fn classify_key(key: &EncodedKey) -> EntryKind {
	storage_key(key).0
}

pub fn classify_range(range: &EncodedKeyRange) -> Option<EntryKind> {
	if let (Some(start), Some(_end)) = RowKeyRange::decode(range) {
		return row_storage_key(start.storage, <StorageRowKey as BoundedKey>::low())
			.map(|_| EntryKind::Source(start.storage, EntryLayout::Row));
	}

	if let (Some(start), Some(_end)) = SeriesRowKeyRange::decode(range) {
		return series_storage_key(start, <StorageSeriesKey as BoundedKey>::low())
			.map(|_| EntryKind::Source(start, EntryLayout::Series));
	}

	if let (Some(start), Some(_end)) = PartitionedRowKeyRange::decode(range) {
		return partitioned_row_storage_key(start.storage, <StoragePartitionedRowKey as BoundedKey>::low())
			.map(|_| EntryKind::PartitionedSource(start.storage, EntryLayout::Row));
	}

	if let (Some(start), Some(_end)) = PartitionedSeriesRowKeyRange::decode(range) {
		return partitioned_series_storage_key(start, <StoragePartitionedSeriesKey as BoundedKey>::low())
			.map(|_| EntryKind::PartitionedSource(start, EntryLayout::Series));
	}

	if let Some(storage) = SortedViewRowKey::range_storage_of(range) {
		return Some(EntryKind::Source(storage, EntryLayout::SortedView));
	}

	if let Some(storage) = PartitionedSortedViewRowKey::range_storage_of(range) {
		return Some(EntryKind::PartitionedSource(storage, EntryLayout::SortedView));
	}

	None
}

#[derive(Debug, Clone)]
pub struct MultiVersionRow<K = EncodedKey> {
	pub key: K,
	pub bytes: EncodedBytes,
	pub version: CommitVersion,
}

#[derive(Debug, Clone)]
pub struct SingleVersionRow {
	pub key: EncodedKey,
	pub bytes: EncodedBytes,
}

#[derive(Debug, Clone)]
pub struct MultiVersionBatch<K = EncodedKey> {
	pub items: Vec<MultiVersionRow<K>>,

	pub has_more: bool,
}

impl<K> MultiVersionBatch<K> {
	pub fn empty() -> Self {
		Self {
			items: Vec::new(),
			has_more: false,
		}
	}

	pub fn is_empty(&self) -> bool {
		self.items.is_empty()
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct WalkStep(NonZeroU64);

impl WalkStep {
	pub const fn new(entries: NonZeroU64) -> Self {
		Self(entries)
	}

	pub const fn of(entries: u64) -> Self {
		match NonZeroU64::new(entries) {
			Some(entries) => Self(entries),
			None => panic!("a walk step must hold at least one entry"),
		}
	}

	pub const fn entries(self) -> u64 {
		self.0.get()
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash)]
pub struct RowLimit(NonZeroU64);

impl RowLimit {
	pub const fn new(rows: NonZeroU64) -> Self {
		Self(rows)
	}

	pub const fn of(rows: u64) -> Self {
		match NonZeroU64::new(rows) {
			Some(rows) => Self(rows),
			None => panic!("a row limit must hold at least one row"),
		}
	}

	pub const fn rows(self) -> u64 {
		self.0.get()
	}
}

pub trait MultiVersionCommit: Send + Sync {
	fn commit(&self, deltas: CowVec<Delta>, version: CommitVersion) -> Result<(), ValueError>;
}

pub trait MultiVersionGet: Send + Sync {
	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		version: CommitVersion,
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError>;
}

pub trait MultiVersionGetPrevious: Send + Sync {
	fn get_previous(
		&self,
		ctx: &TransactionContext,
		keys: &[TaggedKey],
		before_version: CommitVersion,
	) -> Result<Vec<Option<MultiVersionRow<TaggedKey>>>, ValueError>;
}

pub trait MultiVersionStore:
	Send + Sync + Clone + MultiVersionCommit + MultiVersionGet + MultiVersionGetPrevious + 'static
{
}

pub trait WalCheckpoint: Send + Sync + 'static {
	fn make_durable(&self) -> Result<CommitVersion, ValueError>;

	fn saved_through(&self, version: CommitVersion) -> Result<(), ValueError>;
}

pub trait WalFloorCheckpoint: Send + Sync + 'static {
	fn make_durable(&self, through: Lsn) -> Result<(), ValueError>;

	fn saved_through(&self, through: Lsn) -> Result<(), ValueError>;

	fn durable_head(&self) -> Result<Option<Lsn>, ValueError>;

	fn appended_head(&self) -> Result<Option<Lsn>, ValueError>;
}

#[derive(Debug, Clone)]
pub struct SingleVersionBatch {
	pub items: Vec<SingleVersionRow>,

	pub has_more: bool,
}

impl SingleVersionBatch {
	pub fn empty() -> Self {
		Self {
			items: Vec::new(),
			has_more: false,
		}
	}

	pub fn is_empty(&self) -> bool {
		self.items.is_empty()
	}
}

pub trait SingleVersionCommit: Send + Sync {
	fn commit(&mut self, deltas: CowVec<Delta>) -> Result<(), ValueError>;
}

pub trait SingleVersionGet: Send + Sync {
	fn get(
		&self,
		ctx: &TransactionContext,
		keys: &[EncodedKey],
	) -> Result<Vec<Option<SingleVersionRow>>, ValueError>;
}

pub trait SingleVersionRange: Send + Sync {
	fn range_batch(
		&self,
		ctx: &TransactionContext,
		range: EncodedKeyRange,
		batch_size: u64,
	) -> Result<SingleVersionBatch, ValueError>;

	fn range(&self, ctx: &TransactionContext, range: EncodedKeyRange) -> Result<SingleVersionBatch, ValueError> {
		self.range_batch(ctx, range, 1024)
	}

	fn prefix(&self, ctx: &TransactionContext, prefix: &EncodedKey) -> Result<SingleVersionBatch, ValueError> {
		self.range(ctx, EncodedKeyRange::prefix(prefix))
	}
}

pub trait SingleVersionRangeRev: Send + Sync {
	fn range_rev_batch(
		&self,
		ctx: &TransactionContext,
		range: EncodedKeyRange,
		batch_size: u64,
	) -> Result<SingleVersionBatch, ValueError>;

	fn range_rev(
		&self,
		ctx: &TransactionContext,
		range: EncodedKeyRange,
	) -> Result<SingleVersionBatch, ValueError> {
		self.range_rev_batch(ctx, range, 1024)
	}

	fn prefix_rev(&self, ctx: &TransactionContext, prefix: &EncodedKey) -> Result<SingleVersionBatch, ValueError> {
		self.range_rev(ctx, EncodedKeyRange::prefix(prefix))
	}
}

pub trait SingleVersionStore:
	Send + Sync + Clone + SingleVersionCommit + SingleVersionGet + SingleVersionRange + SingleVersionRangeRev + 'static
{
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests;
