// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{bytes::EncodedBytes, shape::registered::RegisteredRowShape};
use reifydb_model::{
	interface::catalog::{
		id::{
			buffer::QueueId,
			object::{NamespaceId, ViewId},
		},
		partition::PartitionColumn,
		series::SeriesKey,
		view::View,
	},
	sort::SortDirection,
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, dictionary::DictionaryId, sumtype::SumTypeId},
};

use crate::catalog::name::{NameAllowed, QualifiedName};

#[derive(Debug, Clone)]
pub struct ViewColumnToCreate {
	pub name: Fragment,
	pub fragment: Fragment,
	pub constraint: TypeConstraint,
	pub dictionary_id: Option<DictionaryId>,
}

#[derive(Debug, Clone)]
pub struct ViewToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub columns: Vec<ViewColumnToCreate>,
	pub storage: ViewStorage,
	pub sort: Vec<ViewSortToCreate>,
}

impl ViewToCreate {
	pub fn qualified(&self) -> QualifiedName<'_> {
		QualifiedName {
			namespace: self.namespace,
			name: &self.name,
		}
	}
}

#[derive(Debug, Clone)]
pub enum ViewStorage {
	Table {
		partition_by: Vec<PartitionColumn>,
	},
	RingBuffer {
		capacity: u64,
		partition_by: Vec<PartitionColumn>,
	},
	Series {
		key: SeriesKey,
		tag: Option<SumTypeId>,
		partition_by: Vec<PartitionColumn>,
	},
	Queue {
		queue: QueueId,
		partition_by: Vec<PartitionColumn>,
	},
}

impl ViewStorage {
	pub fn partition_by(&self) -> &[PartitionColumn] {
		match self {
			ViewStorage::Table {
				partition_by,
			} => partition_by,
			ViewStorage::RingBuffer {
				partition_by,
				..
			} => partition_by,
			ViewStorage::Series {
				partition_by,
				..
			} => partition_by,
			ViewStorage::Queue {
				partition_by,
				..
			} => partition_by,
		}
	}
}

impl Default for ViewStorage {
	fn default() -> Self {
		ViewStorage::Table {
			partition_by: Vec::new(),
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub struct ViewSortToCreate {
	pub column: String,
	pub direction: SortDirection,
}

pub trait ViewCatalog {
	fn find_view(&self, txn: &mut Transaction<'_>, id: ViewId) -> Result<Option<View>, ValueError>;

	fn find_view_by_name(
		&self,
		txn: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: &str,
	) -> Result<Option<View>, ValueError>;

	fn get_view(&self, txn: &mut Transaction<'_>, id: ViewId) -> Result<View, ValueError>;

	fn create_deferred_view(&self, txn: &mut AdminTransaction, to_create: ViewToCreate)
	-> Result<View, ValueError>;

	fn create_deferred_view_allowing(
		&self,
		txn: &mut AdminTransaction,
		to_create: ViewToCreate,
		allowed: NameAllowed,
	) -> Result<View, ValueError>;

	fn find_view_shape(&self, txn: &mut Transaction<'_>, view: &View) -> Result<RegisteredRowShape, ValueError>;

	fn create_transactional_view(
		&self,
		txn: &mut AdminTransaction,
		to_create: ViewToCreate,
	) -> Result<View, ValueError>;

	fn drop_view(&self, txn: &mut AdminTransaction, view: View) -> Result<(), ValueError>;

	fn list_views_all(&self, txn: &mut Transaction<'_>) -> Result<Vec<View>, ValueError>;

	fn view_queue_id(&self, row: &EncodedBytes) -> QueueId;
}
