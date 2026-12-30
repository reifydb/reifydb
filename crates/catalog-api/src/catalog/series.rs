// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		id::{buffer::SeriesId, column::ColumnId, durability::Durability, object::NamespaceId},
		partition::PartitionColumn,
		property::ColumnPropertyKind,
		series::{Series, SeriesEncoding, SeriesKey, SeriesPartitionMetadata},
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, dictionary::DictionaryId, partition::Partition, sumtype::SumTypeId},
};

use crate::catalog::name::QualifiedName;

#[derive(Debug, Clone)]
pub struct SeriesColumnToCreate {
	pub name: Fragment,
	pub fragment: Fragment,
	pub constraint: TypeConstraint,
	pub properties: Vec<ColumnPropertyKind>,
	pub dictionary_id: Option<DictionaryId>,
}

#[derive(Debug, Clone)]
pub struct SeriesToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub columns: Vec<SeriesColumnToCreate>,
	pub tag: Option<SumTypeId>,
	pub key: SeriesKey,
	pub partition_by: Vec<PartitionColumn>,
	pub time: TimeSource,
	pub encoding: Option<SeriesEncoding>,
	pub durability: Durability,
}

impl SeriesToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

pub trait SeriesCatalog {
	fn find_series(&self, txn: &mut Transaction<'_>, id: SeriesId) -> Result<Option<Series>, ValueError>;

	fn find_series_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Series>, ValueError>;

	fn get_series(&self, txn: &mut Transaction<'_>, id: SeriesId) -> Result<Series, ValueError>;

	fn find_series_shape(
		&self,
		txn: &mut Transaction<'_>,
		series: &Series,
	) -> Result<RegisteredRowShape, ValueError>;

	fn create_series(&self, txn: &mut AdminTransaction, to_create: SeriesToCreate) -> Result<Series, ValueError>;

	fn create_series_with_id(
		&self,
		txn: &mut AdminTransaction,
		series_id: SeriesId,
		to_create: SeriesToCreate,
		column_ids: &[ColumnId],
	) -> Result<Series, ValueError>;

	fn drop_series(&self, txn: &mut AdminTransaction, series: Series) -> Result<(), ValueError>;

	fn list_series(&self, txn: &mut Transaction<'_>) -> Result<Vec<Series>, ValueError>;

	fn find_series_metadata(
		&self,
		txn: &mut Transaction<'_>,
		id: SeriesId,
		partitions: &[Partition],
	) -> Result<Vec<Option<SeriesPartitionMetadata>>, ValueError>;

	fn merge_series_metadata(
		&self,
		txn: &mut Transaction<'_>,
		series_id: SeriesId,
		changes: Vec<(
			Partition,
			Box<
				dyn Fn(Option<SeriesPartitionMetadata>) -> Option<SeriesPartitionMetadata>
					+ Send
					+ Sync,
			>,
		)>,
	) -> Result<(), ValueError>;
}
