// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::catalog::series::{SeriesCatalog, SeriesToCreate};
use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::interface::catalog::{
	id::{buffer::SeriesId, column::ColumnId, object::NamespaceId},
	series::{Series, SeriesPartitionMetadata},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::catalog::CatalogImpl;

impl SeriesCatalog for CatalogImpl {
	fn find_series(&self, txn: &mut Transaction<'_>, id: SeriesId) -> Result<Option<Series>, ValueError> {
		CatalogImpl::find_series(self, txn, id)
	}

	fn find_series_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Series>, ValueError> {
		CatalogImpl::find_series_by_name(self, txn, namespace, name)
	}

	fn get_series(&self, txn: &mut Transaction<'_>, id: SeriesId) -> Result<Series, ValueError> {
		CatalogImpl::get_series(self, txn, id)
	}

	fn find_series_shape(
		&self,
		txn: &mut Transaction<'_>,
		series: &Series,
	) -> Result<RegisteredRowShape, ValueError> {
		CatalogImpl::find_series_shape(self, txn, series)
	}

	fn create_series(&self, txn: &mut AdminTransaction, to_create: SeriesToCreate) -> Result<Series, ValueError> {
		CatalogImpl::create_series(self, txn, to_create)
	}

	fn create_series_with_id(
		&self,
		txn: &mut AdminTransaction,
		series_id: SeriesId,
		to_create: SeriesToCreate,
		column_ids: &[ColumnId],
	) -> Result<Series, ValueError> {
		CatalogImpl::create_series_with_id(self, txn, series_id, to_create, column_ids)
	}

	fn drop_series(&self, txn: &mut AdminTransaction, series: Series) -> Result<(), ValueError> {
		CatalogImpl::drop_series(self, txn, series)
	}

	fn list_series(&self, txn: &mut Transaction<'_>) -> Result<Vec<Series>, ValueError> {
		CatalogImpl::list_series(self, txn)
	}

	fn find_series_metadata(
		&self,
		txn: &mut Transaction<'_>,
		id: SeriesId,
		partitions: &[Partition],
	) -> Result<Vec<Option<SeriesPartitionMetadata>>, ValueError> {
		CatalogImpl::find_series_metadata(self, txn, id, partitions)
	}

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
	) -> Result<(), ValueError> {
		CatalogImpl::merge_series_metadata(self, txn, series_id, changes)
	}
}
