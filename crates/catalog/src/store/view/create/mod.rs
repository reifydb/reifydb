// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::{RowFamily, id::RowShapeId};
use reifydb_model::{
	interface::catalog::{
		column::Column,
		id::{
			buffer::QueueId,
			object::{NamespaceId, ViewId},
		},
		partition::{PartitionColumn, encode_partition_by},
		ringbuffer::{RingBufferMetadata, encode_ringbuffer_metadata},
		series::SeriesKey,
		storage::StorageId,
		view::{
			QueueView, RingBufferView, SeriesView, TableView, View, ViewKind, ViewSortKey, ViewStorageKind,
		},
	},
	key::{
		catalog::object::{ViewKey, ViewQueueKey, ViewRingBufferKey},
		namespace::NamespaceViewKey,
		ringbuffer::RingBufferMetadataKey,
	},
	row::row_shape_from_columns,
	sort::SortDirection,
};
use reifydb_transaction::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, dictionary::DictionaryId, sumtype::SumTypeId},
};

use crate::{
	CatalogStore,
	error::{CatalogError, kind::CatalogObjectKind},
	store::{
		column::create::ColumnToCreate,
		definition::{
			reject_columns_named_twice, reject_invalid_partition_by, reject_too_many_columns,
			reject_zero_capacity, reject_zero_tag,
		},
		sequence::system::SystemSequence,
		view::shape::{encode_view_sort, resolve_view_sort, view, view_namespace, view_queue, view_ringbuffer},
	},
};

#[derive(Debug, Clone)]
pub struct ViewColumnToCreate {
	pub name: Fragment,
	pub fragment: Fragment,
	pub constraint: TypeConstraint,
	pub dictionary_id: Option<DictionaryId>,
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

#[derive(Debug, Clone)]
pub struct ViewToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub columns: Vec<ViewColumnToCreate>,
	pub storage: ViewStorage,
	pub sort: Vec<ViewSortToCreate>,
}

impl CatalogStore {
	pub(crate) fn create_deferred_view(
		txn: &mut AdminTransaction,
		to_create: ViewToCreate,
	) -> Result<View, ValueError> {
		Self::create_view(txn, to_create, ViewKind::Deferred)
	}

	pub(crate) fn create_transactional_view(
		txn: &mut AdminTransaction,
		to_create: ViewToCreate,
	) -> Result<View, ValueError> {
		Self::create_view(txn, to_create, ViewKind::Transactional)
	}

	fn create_view(
		txn: &mut AdminTransaction,
		to_create: ViewToCreate,
		kind: ViewKind,
	) -> Result<View, ValueError> {
		Self::validate_view(&to_create)?;
		let namespace_id = to_create.namespace;
		Self::reject_existing_view(txn, namespace_id, &to_create.name)?;

		let view_id = SystemSequence::next_view_id(txn)?;
		let columns = Self::insert_columns_for_view(txn, view_id, to_create.clone())?;
		let sort = resolve_view_sort(&to_create.sort, &columns)?;
		let family = match &to_create.storage {
			ViewStorage::Table {
				..
			} => RowFamily::Table,
			ViewStorage::RingBuffer {
				..
			} => RowFamily::RingBuffer,
			ViewStorage::Series {
				..
			} => RowFamily::Series,
			ViewStorage::Queue {
				..
			} => RowFamily::Queue,
		};
		let fields = row_shape_from_columns(family, &columns).fields().to_vec();
		let row_shape = Self::register_row_shape(&mut Transaction::Admin(&mut *txn), family, fields)?.id();
		Self::store_view(txn, view_id, namespace_id, &to_create, &sort, kind, row_shape)?;
		Self::link_view_to_namespace(txn, namespace_id, view_id, to_create.name.text())?;
		Self::initialize_view_family_metadata(txn, view_id, &to_create.storage)?;

		let name = to_create.name.text().to_string();
		Ok(Self::built_view(view_id, namespace_id, name, kind, to_create.storage, sort, columns, row_shape))
	}

	fn validate_view(to_create: &ViewToCreate) -> Result<(), ValueError> {
		reject_invalid_partition_by(
			CatalogObjectKind::View,
			&to_create.name,
			to_create.storage.partition_by(),
		)?;
		if let ViewStorage::Series {
			tag,
			..
		} = &to_create.storage
		{
			reject_zero_tag(CatalogObjectKind::View, &to_create.name, *tag)?;
		}
		if let ViewStorage::RingBuffer {
			capacity,
			..
		} = &to_create.storage
		{
			reject_zero_capacity(CatalogObjectKind::View, &to_create.name, *capacity)?;
		}
		Ok(())
	}

	fn built_view(
		id: ViewId,
		namespace: NamespaceId,
		name: String,
		kind: ViewKind,
		storage: ViewStorage,
		sort: Vec<ViewSortKey>,
		columns: Vec<Column>,
		row_shape: RowShapeId,
	) -> View {
		match storage {
			ViewStorage::Table {
				partition_by,
			} => View::Table(TableView {
				id,
				namespace,
				name,
				kind,
				columns,
				row_shape,
				primary_key: None,
				partition_by,
				sort,
			}),
			ViewStorage::RingBuffer {
				capacity,
				partition_by,
			} => View::RingBuffer(RingBufferView {
				id,
				namespace,
				name,
				kind,
				columns,
				row_shape,
				primary_key: None,
				partition_by,
				capacity,
				sort,
			}),
			ViewStorage::Series {
				key,
				tag,
				partition_by,
			} => View::Series(SeriesView {
				id,
				namespace,
				name,
				kind,
				columns,
				row_shape,
				primary_key: None,
				partition_by,
				key,
				tag,
				sort,
			}),
			ViewStorage::Queue {
				queue,
				partition_by,
			} => View::Queue(QueueView {
				id,
				namespace,
				name,
				kind,
				columns,
				row_shape,
				primary_key: None,
				partition_by,
				queue,
				sort,
			}),
		}
	}

	#[inline]
	fn reject_existing_view(
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		let Some(view) =
			CatalogStore::find_view_by_name(&mut Transaction::Admin(&mut *txn), namespace_id, name.text())?
		else {
			return Ok(());
		};
		let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
		Err(CatalogError::AlreadyExists {
			kind: CatalogObjectKind::View,
			namespace: namespace.name().to_string(),
			name: view.name().to_string(),
			fragment: name.clone(),
		}
		.into())
	}

	fn store_view(
		txn: &mut AdminTransaction,
		view: ViewId,
		namespace: NamespaceId,
		to_create: &ViewToCreate,
		sort: &[ViewSortKey],
		kind: ViewKind,
		row_shape: RowShapeId,
	) -> Result<(), ValueError> {
		let mut row = view::allocate();
		view::set_row_shape(&mut row, row_shape.0);
		view::set_id(&mut row, u64::from(view));
		view::set_namespace(&mut row, u64::from(namespace));
		view::set_name(&mut row, to_create.name.text());
		view::set_kind(
			&mut row,
			match kind {
				ViewKind::Deferred => 0,
				ViewKind::Transactional => 1,
			},
		);
		view::set_primary_key(&mut row, 0u64);
		view::set_sort(&mut row, encode_view_sort(sort));
		view::set_partition_by(&mut row, encode_partition_by(to_create.storage.partition_by()));

		match &to_create.storage {
			ViewStorage::Table {
				..
			} => {
				view::set_storage_kind(&mut row, ViewStorageKind::Table as u8);
				view::set_key_column(&mut row, "");
				view::set_key_kind(&mut row, 0u8);
				view::set_precision(&mut row, 0u8);
				view::set_tag_id(&mut row, 0u64);
			}
			ViewStorage::RingBuffer {
				capacity,
				..
			} => {
				view::set_storage_kind(&mut row, ViewStorageKind::RingBuffer as u8);
				let mut ringbuffer = view_ringbuffer::allocate();
				view_ringbuffer::set_capacity(&mut ringbuffer, *capacity);
				txn.set(vec![(ViewRingBufferKey::new(view).into(), ringbuffer.freeze().into())])?;
				view::set_key_column(&mut row, "");
				view::set_key_kind(&mut row, 0u8);
				view::set_precision(&mut row, 0u8);
				view::set_tag_id(&mut row, 0u64);
			}
			ViewStorage::Series {
				key,
				tag,
				..
			} => {
				view::set_storage_kind(&mut row, ViewStorageKind::Series as u8);
				view::set_key_column(&mut row, key.column());
				let (key_kind_u8, precision_u8) = match key {
					SeriesKey::DateTime {
						precision,
						..
					} => (0u8, *precision as u8),
					SeriesKey::Integer {
						..
					} => (1u8, 0u8),
				};
				view::set_key_kind(&mut row, key_kind_u8);
				view::set_precision(&mut row, precision_u8);
				view::set_tag_id(&mut row, tag.map(|t| t.0).unwrap_or(0));
			}
			ViewStorage::Queue {
				queue,
				..
			} => {
				view::set_storage_kind(&mut row, ViewStorageKind::Queue as u8);
				let mut queue_row = view_queue::allocate();
				view_queue::set_queue(&mut queue_row, queue.0);
				txn.set(vec![(ViewQueueKey::new(view).into(), queue_row.freeze().into())])?;
				view::set_key_column(&mut row, "");
				view::set_key_kind(&mut row, 0u8);
				view::set_precision(&mut row, 0u8);
				view::set_tag_id(&mut row, 0u64);
			}
		}

		txn.set(vec![(ViewKey::new(view).into(), row.freeze().into())])?;

		Ok(())
	}

	fn initialize_view_family_metadata(
		txn: &mut AdminTransaction,
		view: ViewId,
		storage: &ViewStorage,
	) -> Result<(), ValueError> {
		match storage {
			ViewStorage::Table {
				..
			} => Ok(()),
			ViewStorage::RingBuffer {
				partition_by,
				..
			} => {
				if partition_by.is_empty() {
					let row = encode_ringbuffer_metadata(&RingBufferMetadata::default());
					txn.set(vec![(
						RingBufferMetadataKey::new(StorageId::View(view)).into(),
						row.into_bytes(),
					)])?;
				}
				Ok(())
			}
			ViewStorage::Series {
				..
			}
			| ViewStorage::Queue {
				..
			} => Ok(()),
		}
	}

	fn link_view_to_namespace(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		view: ViewId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut row = view_namespace::allocate();
		view_namespace::set_id(&mut row, u64::from(view));
		view_namespace::set_name(&mut row, name);
		txn.set(vec![(NamespaceViewKey::new(namespace, view).into(), row.freeze().into())])?;
		Ok(())
	}

	fn insert_columns_for_view(
		txn: &mut AdminTransaction,
		view: ViewId,
		to_create: ViewToCreate,
	) -> Result<Vec<Column>, ValueError> {
		reject_too_many_columns(CatalogObjectKind::View, &to_create.name, to_create.columns.len())?;
		let mut columns = Vec::new();
		let namespace = Self::get_namespace(&mut Transaction::Admin(&mut *txn), to_create.namespace)?;
		reject_columns_named_twice(
			CatalogObjectKind::View,
			namespace.name(),
			&to_create.name,
			to_create.columns.iter().map(|column| (&column.name, &column.constraint)),
		)?;

		for column_to_create in to_create.columns.into_iter() {
			columns.push(Self::create_column(
				txn,
				view,
				ColumnToCreate {
					fragment: Some(column_to_create.fragment.clone()),
					namespace_name: namespace.name().to_string(),
					object_name: to_create.name.text().to_string(),
					column: column_to_create.name.text().to_string(),
					constraint: column_to_create.constraint.clone(),
					properties: vec![],
					auto_increment: false,
					dictionary_id: column_to_create.dictionary_id,
				},
			)?);
		}
		Ok(columns)
	}
}

#[cfg(test)]
pub mod tests;
