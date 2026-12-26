// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::registered::RegisteredRowShape;
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		change::CatalogTrackSeriesChangeOperations,
		id::{buffer::SeriesId, column::ColumnId, durability::Durability, object::NamespaceId},
		partition::PartitionColumn,
		property::ColumnPropertyKind,
		series::{Series, SeriesEncoding, SeriesKey, SeriesPartitionMetadata},
	},
	internal,
	key::catalog::object::SumTypeKey,
};
use reifydb_transaction::{
	change::TransactionalSeriesChanges,
	transaction::{Transaction, admin::AdminTransaction},
};
use reifydb_value::{
	error,
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, dictionary::DictionaryId, partition::Partition, sumtype::SumTypeId},
};
use tracing::{instrument, warn};

use crate::{
	CatalogStore,
	catalog::{Catalog, name::QualifiedName},
	error::kind::NameKind,
	store::series::create::{
		SeriesColumnToCreate as StoreSeriesColumnToCreate, SeriesToCreate as StoreSeriesToCreate,
	},
};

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

impl From<SeriesColumnToCreate> for StoreSeriesColumnToCreate {
	fn from(col: SeriesColumnToCreate) -> Self {
		StoreSeriesColumnToCreate {
			name: col.name,
			fragment: col.fragment,
			constraint: col.constraint,
			properties: col.properties,
			dictionary_id: col.dictionary_id,
		}
	}
}

impl From<SeriesToCreate> for StoreSeriesToCreate {
	fn from(to_create: SeriesToCreate) -> Self {
		StoreSeriesToCreate {
			name: to_create.name,
			namespace: to_create.namespace,
			columns: to_create.columns.into_iter().map(|c| c.into()).collect(),
			tag: to_create.tag,
			key: to_create.key,
			partition_by: to_create.partition_by,
			time: to_create.time,
			encoding: to_create.encoding,
			durability: to_create.durability,
		}
	}
}

impl Catalog {
	#[instrument(name = "catalog::series::find", level = "trace", skip(self, txn))]
	pub fn find_series(&self, txn: &mut Transaction<'_>, id: SeriesId) -> Result<Option<Series>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(series) = self.cache.find_series_at(id, cmd.version()) {
					return Ok(Some(series));
				}
				if let Some(series) =
					CatalogStore::find_series(&mut Transaction::Command(&mut *cmd), id)?
				{
					warn!("Series {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(series));
				}
				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(series) = TransactionalSeriesChanges::find_series(admin, id) {
					return Ok(Some(series.clone()));
				}
				if TransactionalSeriesChanges::is_series_deleted(admin, id) {
					return Ok(None);
				}
				if let Some(series) = self.cache.find_series_at(id, admin.version()) {
					return Ok(Some(series));
				}
				if let Some(series) =
					CatalogStore::find_series(&mut Transaction::Admin(&mut *admin), id)?
				{
					warn!("Series {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(series));
				}
				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(series) = self.cache.find_series_at(id, qry.version()) {
					return Ok(Some(series));
				}
				if let Some(series) = CatalogStore::find_series(&mut Transaction::Query(&mut *qry), id)?
				{
					warn!("Series {:?} found in storage but not in CatalogCache", id);
					return Ok(Some(series));
				}
				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(series) = TransactionalSeriesChanges::find_series(t.inner, id) {
					return Ok(Some(series.clone()));
				}
				if TransactionalSeriesChanges::is_series_deleted(t.inner, id) {
					return Ok(None);
				}
				if let Some(series) =
					CatalogStore::find_series(&mut Transaction::Admin(&mut *t.inner), id)?
				{
					return Ok(Some(series));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::series::find_by_name", level = "trace", skip(self, txn, name))]
	pub fn find_series_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<Series>, ValueError> {
		match txn.reborrow() {
			Transaction::Command(cmd) => {
				if let Some(series) = self.cache.find_series_by_name_at(namespace, name, cmd.version())
				{
					return Ok(Some(series));
				}
				if let Some(series) = CatalogStore::find_series_by_name(
					&mut Transaction::Command(&mut *cmd),
					namespace,
					name,
				)? {
					warn!(
						"Series '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(series));
				}
				Ok(None)
			}
			Transaction::Admin(admin) => {
				if let Some(series) =
					TransactionalSeriesChanges::find_series_by_name(admin, namespace, name)
				{
					return Ok(Some(series.clone()));
				}
				if TransactionalSeriesChanges::is_series_deleted_by_name(admin, namespace, name) {
					return Ok(None);
				}
				if let Some(series) =
					self.cache.find_series_by_name_at(namespace, name, admin.version())
				{
					return Ok(Some(series));
				}
				if let Some(series) = CatalogStore::find_series_by_name(
					&mut Transaction::Admin(&mut *admin),
					namespace,
					name,
				)? {
					warn!(
						"Series '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(series));
				}
				Ok(None)
			}
			Transaction::Query(qry) => {
				if let Some(series) = self.cache.find_series_by_name_at(namespace, name, qry.version())
				{
					return Ok(Some(series));
				}
				if let Some(series) = CatalogStore::find_series_by_name(
					&mut Transaction::Query(&mut *qry),
					namespace,
					name,
				)? {
					warn!(
						"Series '{}' in namespace {:?} found in storage but not in CatalogCache",
						name, namespace
					);
					return Ok(Some(series));
				}
				Ok(None)
			}
			Transaction::Test(t) => {
				if let Some(series) =
					TransactionalSeriesChanges::find_series_by_name(t.inner, namespace, name)
				{
					return Ok(Some(series.clone()));
				}
				if TransactionalSeriesChanges::is_series_deleted_by_name(t.inner, namespace, name) {
					return Ok(None);
				}
				if let Some(series) = CatalogStore::find_series_by_name(
					&mut Transaction::Admin(&mut *t.inner),
					namespace,
					name,
				)? {
					return Ok(Some(series));
				}
				Ok(None)
			}
		}
	}

	#[instrument(name = "catalog::series::get", level = "trace", skip(self, txn))]
	pub fn get_series(&self, txn: &mut Transaction<'_>, id: SeriesId) -> Result<Series, ValueError> {
		self.find_series(txn, id)?.ok_or_else(|| {
			error!(internal!(
				"Series with ID {:?} not found in catalog. This indicates a critical catalog inconsistency.",
				id
			))
		})
	}

	pub fn find_series_shape(
		&self,
		txn: &mut Transaction<'_>,
		series: &Series,
	) -> Result<RegisteredRowShape, ValueError> {
		self.registered_row_shape(txn, series.row_shape)
	}

	#[instrument(name = "catalog::series::create", level = "info", skip(self, txn, to_create))]
	pub fn create_series(
		&self,
		txn: &mut AdminTransaction,
		to_create: SeriesToCreate,
	) -> Result<Series, ValueError> {
		self.reject_name_taken(&mut Transaction::Admin(&mut *txn), to_create.qualified(), NameKind::Series)?;
		if let Some(tag) = to_create.tag {
			txn.mark_read(&SumTypeKey::new(tag).into())?;
		}
		let series = CatalogStore::create_series(txn, to_create.into())?;
		let namespace = self.get_namespace(&mut Transaction::Admin(&mut *txn), series.namespace)?;
		txn.track_series_created(namespace.name(), series.clone())?;

		Ok(series)
	}

	pub fn create_series_with_id(
		&self,
		txn: &mut AdminTransaction,
		series_id: SeriesId,
		to_create: SeriesToCreate,
		column_ids: &[ColumnId],
	) -> Result<Series, ValueError> {
		let series = CatalogStore::create_series_with_id(txn, series_id, to_create.into(), column_ids)?;
		let namespace = self.get_namespace(&mut Transaction::Admin(&mut *txn), series.namespace)?;
		txn.track_series_created(namespace.name(), series.clone())?;

		Ok(series)
	}

	#[instrument(name = "catalog::series::drop", level = "info", skip(self, txn))]
	pub fn drop_series(&self, txn: &mut AdminTransaction, series: Series) -> Result<(), ValueError> {
		for block in CatalogStore::list_column_blocks_for_series(&mut Transaction::Admin(&mut *txn), series.id)?
		{
			self.drop_column_block(txn, block.id)?;
		}
		CatalogStore::drop_series(txn, series.id)?;
		let namespace = self.get_namespace(&mut Transaction::Admin(&mut *txn), series.namespace)?;
		txn.track_series_deleted(namespace.name(), series)?;
		Ok(())
	}

	#[instrument(name = "catalog::series::list", level = "trace", skip(self, txn))]
	pub fn list_series(&self, txn: &mut Transaction<'_>) -> Result<Vec<Series>, ValueError> {
		CatalogStore::list_series(txn)
	}

	#[instrument(name = "catalog::series::find_metadata", level = "trace", skip(self, txn))]
	pub fn find_series_metadata(
		&self,
		txn: &mut Transaction<'_>,
		id: SeriesId,
		partitions: &[Partition],
	) -> Result<Vec<Option<SeriesPartitionMetadata>>, ValueError> {
		CatalogStore::find_series_metadata(txn, id, partitions)
	}

	#[instrument(name = "catalog::series::update_metadata_rebased_txn", level = "trace", skip(self, txn, updates))]
	pub fn update_series_metadata_rebased_txn<F>(
		&self,
		txn: &mut Transaction<'_>,
		series_id: SeriesId,
		updates: Vec<(Partition, SeriesPartitionMetadata, F)>,
	) -> Result<(), ValueError>
	where
		F: Fn(&mut SeriesPartitionMetadata) -> Result<(), ValueError> + Send + Sync + 'static,
	{
		CatalogStore::update_series_metadata_rebased_txn(txn, series_id, updates)
	}
}
