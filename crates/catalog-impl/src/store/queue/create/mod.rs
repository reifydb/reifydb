// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_codec::row::shape::{RowFamily, id::RowShapeId};
use reifydb_model::{
	common::TimeSource,
	interface::catalog::{
		column::Column,
		id::{buffer::QueueId, object::NamespaceId},
		partition::{PartitionColumn, encode_partition_by},
		property::ColumnPropertyKind,
		queue::{Queue, QueueDeduplicate, QueueDispatch, QueueDone, QueueRetry},
		storage::StorageId,
	},
	key::{namespace::NamespaceQueueKey, queue::QueueKey},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	fragment::Fragment,
	value::{constraint::TypeConstraint, dictionary::DictionaryId},
};

use crate::{
	CatalogStore,
	store::{
		column::create::ColumnToCreate,
		definition::{
			namespace_name, reject_columns_named_twice, reject_empty_text, reject_invalid_column_list,
			reject_invalid_partition_by, reject_invalid_time, reject_too_many_columns,
		},
		queue::shape::{encode_deduplicate, encode_dispatch, queue, queue_namespace},
		sequence::system::SystemSequence,
	},
};

#[derive(Debug, Clone)]
pub struct QueueColumnToCreate {
	pub name: Fragment,
	pub fragment: Fragment,
	pub constraint: TypeConstraint,
	pub properties: Vec<ColumnPropertyKind>,
	pub auto_increment: bool,
	pub dictionary_id: Option<DictionaryId>,
}

#[derive(Debug, Clone)]
pub struct QueueToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub columns: Vec<QueueColumnToCreate>,
	pub partition_by: Vec<PartitionColumn>,
	pub dispatch: QueueDispatch,
	pub deduplicate: Option<QueueDeduplicate>,
	pub done: QueueDone,
	pub retry: QueueRetry,
	pub time: TimeSource,
}

use reifydb_value::error::ValueError;

use crate::store::time_source::write_time_source;

impl CatalogStore {
	pub(crate) fn create_queue(txn: &mut AdminTransaction, to_create: QueueToCreate) -> Result<Queue, ValueError> {
		Self::validate_queue(&to_create)?;
		let namespace_id = to_create.namespace;
		Self::reject_existing_queue(txn, namespace_id, &to_create.name)?;

		let queue_id = SystemSequence::next_queue_id(txn)?;

		let columns = Self::insert_queue_columns(txn, queue_id, to_create.clone())?;
		let fields = Self::column_shape_fields(&mut Transaction::Admin(&mut *txn), &columns)?;
		let row_shape = Self::register_row_shape(
			&mut Transaction::Admin(&mut *txn),
			StorageId::Queue(queue_id),
			RowFamily::Queue,
			fields,
		)?
		.id();
		Self::store_queue(txn, queue_id, namespace_id, &to_create, row_shape)?;
		Self::link_queue_to_namespace(txn, namespace_id, queue_id, to_create.name.text())?;

		Ok(Queue {
			columns,
			..Self::queue_without_columns(queue_id, &to_create, row_shape)
		})
	}

	fn validate_queue(to_create: &QueueToCreate) -> Result<(), ValueError> {
		reject_invalid_time(CatalogObjectKind::Queue, &to_create.name, &to_create.time)?;
		reject_invalid_partition_by(CatalogObjectKind::Queue, &to_create.name, &to_create.partition_by)?;
		reject_empty_text(
			CatalogObjectKind::Queue,
			&to_create.name,
			"ordered_by",
			to_create.dispatch.ordered_by(),
		)?;
		if let Some(deduplicate) = &to_create.deduplicate {
			if deduplicate.by.is_empty() {
				return Err(CatalogError::InvalidDefinition {
					kind: CatalogObjectKind::Queue,
					name: to_create.name.text().to_string(),
					field: "deduplicate",
					reason: "must name at least one column".to_string(),
					fragment: to_create.name.clone(),
				}
				.into());
			}
			reject_invalid_column_list(
				CatalogObjectKind::Queue,
				&to_create.name,
				"deduplicate",
				&deduplicate.by,
			)?;
		}
		Ok(())
	}

	fn queue_without_columns(id: QueueId, to_create: &QueueToCreate, row_shape: RowShapeId) -> Queue {
		Queue {
			id,
			namespace: to_create.namespace,
			name: to_create.name.text().to_string(),
			columns: Vec::new(),
			row_shape,
			partition_by: to_create.partition_by.clone(),
			dispatch: to_create.dispatch.clone(),
			deduplicate: to_create.deduplicate.clone(),
			done: to_create.done.clone(),
			retry: to_create.retry.clone(),
			time: to_create.time.clone(),
		}
	}

	#[inline]
	fn reject_existing_queue(
		txn: &mut AdminTransaction,
		namespace_id: NamespaceId,
		name: &Fragment,
	) -> Result<(), ValueError> {
		let Some(queue) = CatalogStore::find_queue_by_name(
			&mut Transaction::Admin(&mut *txn),
			namespace_id,
			name.text(),
		)?
		else {
			return Ok(());
		};
		let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
		Err(CatalogError::AlreadyExists {
			kind: CatalogObjectKind::Queue,
			namespace: namespace.name().to_string(),
			name: queue.name,
			fragment: name.clone(),
		}
		.into())
	}

	fn store_queue(
		txn: &mut AdminTransaction,
		queue_id: QueueId,
		namespace: NamespaceId,
		to_create: &QueueToCreate,
		row_shape: RowShapeId,
	) -> Result<(), ValueError> {
		let mut row = queue::allocate();
		queue::set_row_shape(&mut row, row_shape.0);
		queue::set_id(&mut row, u64::from(queue_id));
		queue::set_namespace(&mut row, u64::from(namespace));
		queue::set_name(&mut row, to_create.name.text());
		queue::set_partition_by(&mut row, encode_partition_by(&to_create.partition_by));
		encode_dispatch(&mut row, &to_create.dispatch);
		if let Some(ttl) = to_create.done.ttl {
			queue::set_done_ttl(&mut row, ttl);
		}
		queue::set_retry_attempts(&mut row, to_create.retry.attempts);
		queue::set_retry_backoff(&mut row, to_create.retry.backoff);
		encode_deduplicate(&mut row, to_create.deduplicate.as_ref());

		write_time_source(&queue::SHAPE, &mut row, queue::TIME_DOMAIN, queue::TS, &to_create.time);

		txn.set(vec![(QueueKey::new(queue_id).into(), row.freeze().into())])?;

		Ok(())
	}

	fn link_queue_to_namespace(
		txn: &mut AdminTransaction,
		namespace: NamespaceId,
		queue_id: QueueId,
		name: &str,
	) -> Result<(), ValueError> {
		let mut row = queue_namespace::allocate();
		queue_namespace::set_id(&mut row, u64::from(queue_id));
		queue_namespace::set_name(&mut row, name);

		txn.set(vec![(NamespaceQueueKey::new(namespace, queue_id).into(), row.freeze().into())])?;

		Ok(())
	}

	fn insert_queue_columns(
		txn: &mut AdminTransaction,
		queue_id: QueueId,
		to_create: QueueToCreate,
	) -> Result<Vec<Column>, ValueError> {
		reject_too_many_columns(CatalogObjectKind::Queue, &to_create.name, to_create.columns.len())?;
		let namespace = namespace_name(txn, to_create.namespace)?;
		reject_columns_named_twice(
			CatalogObjectKind::Queue,
			&namespace,
			&to_create.name,
			to_create.columns.iter().map(|column| (&column.name, &column.constraint)),
		)?;
		let mut columns = Vec::new();
		for col in to_create.columns.into_iter() {
			columns.push(CatalogStore::create_column(
				txn,
				queue_id,
				ColumnToCreate {
					fragment: Some(col.fragment.clone()),
					namespace_name: String::new(),
					object_name: String::new(),
					column: col.name.text().to_string(),
					constraint: col.constraint,
					properties: col.properties,
					auto_increment: col.auto_increment,
					dictionary_id: col.dictionary_id,
				},
			)?);
		}

		Ok(columns)
	}
}

#[cfg(test)]
mod tests;
