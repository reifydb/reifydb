// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{bytes::EncodedBytes, catalog::EncodedCatalogRow, shape::id::RowShapeId};
use reifydb_model::{
	interface::catalog::{
		id::{
			buffer::QueueId,
			object::{NamespaceId, ViewId},
		},
		partition::{PartitionColumn, decode_partition_by},
		series::SeriesKey,
		view::{QueueView, RingBufferView, SeriesView, TableView, View, ViewKind, ViewStorageKind},
	},
	key::{
		catalog::object::{ViewKey, ViewQueueKey, ViewRingBufferKey},
		namespace::NamespaceViewKey,
	},
	return_internal_error,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::value::sumtype::SumTypeId;

use crate::{
	CatalogStore,
	store::view::shape::{parse_view_sort, view, view_namespace, view_queue, view_ringbuffer},
};

impl CatalogStore {
	pub(crate) fn find_view(rx: &mut Transaction<'_>, id: ViewId) -> Result<Option<View>, ValueError> {
		let Some(multi) = rx.get(&[ViewKey::new(id).into()])?.pop().flatten() else {
			return Ok(None);
		};

		let bytes = EncodedCatalogRow::from(multi.bytes);
		let columns = Self::list_columns(rx, id)?;
		let primary_key = Self::find_view_primary_key(rx, id)?;
		let view = decode_view(rx, &bytes, columns, primary_key)?;

		Ok(Some(view))
	}

	pub(crate) fn find_view_by_name(
		rx: &mut Transaction<'_>,
		namespace: NamespaceId,
		name: impl AsRef<str>,
	) -> Result<Option<View>, ValueError> {
		let name = name.as_ref();
		let mut stream = rx.range(NamespaceViewKey::full_scan(namespace), RangeScope::All, 1024)?;

		let mut found_view = None;
		for entry in stream.by_ref() {
			let multi = entry?;
			let bytes = EncodedCatalogRow::view(&multi.bytes);
			let view_name = view_namespace::get_name(bytes);
			if name == view_name {
				found_view = Some(ViewId(view_namespace::get_id(bytes)));
				break;
			}
		}

		drop(stream);

		let Some(view) = found_view else {
			return Ok(None);
		};

		Ok(Some(Self::get_view(rx, view)?))
	}

	pub fn view_queue_id(row: &EncodedBytes) -> QueueId {
		QueueId(view_queue::get_queue(EncodedCatalogRow::view(row)))
	}
}

use reifydb_model::interface::catalog::{column::Column, key::PrimaryKey};
use reifydb_transaction_api::multi::RangeScope;
use reifydb_value::{
	error::{Diagnostic, ValueError},
	fragment::Fragment,
};

pub(crate) fn decode_view(
	rx: &mut Transaction<'_>,
	bytes: &EncodedCatalogRow,
	columns: Vec<Column>,
	primary_key: Option<PrimaryKey>,
) -> Result<View, ValueError> {
	let id = ViewId(view::get_id(bytes));
	let namespace = NamespaceId(view::get_namespace(bytes));
	let name = view::get_name(bytes).to_string();

	let kind_raw = view::get_kind(bytes);
	let kind = match kind_raw {
		0 => ViewKind::Deferred,
		1 => ViewKind::Transactional,
		_ => {
			return Err(ValueError(Box::new(Diagnostic {
				code: "CA_026".to_string(),
				rql: None,
				message: format!("unknown view kind: {}", kind_raw),
				fragment: Fragment::None,
				label: Some("invalid view kind value".to_string()),
				help: Some("expected 0 (deferred) or 1 (transactional)".to_string()),
				column: None,
				notes: vec![],
				cause: None,
				operator_chain: None,
			})));
		}
	};

	let row_shape = RowShapeId(view::get_row_shape(bytes));
	let storage_kind = view::get_storage_kind(bytes);
	let sort = parse_view_sort(view::get_sort(bytes), &columns)?;
	let partition_by_encoded = view::get_partition_by(bytes);
	let partition_by: Vec<PartitionColumn> = decode_partition_by(partition_by_encoded)?;

	Ok(match storage_kind {
		x if x == ViewStorageKind::Table as u8 => View::Table(TableView {
			id,
			name,
			namespace,
			kind,
			columns,
			row_shape,
			primary_key,
			partition_by,
			sort,
		}),
		x if x == ViewStorageKind::RingBuffer as u8 => {
			let Some(side) = rx.get(&[ViewRingBufferKey::new(id).into()])?.pop().flatten() else {
				return_internal_error!(
					"view {:?} is a ring buffer view but has no ring buffer row. This indicates a corrupt catalog.",
					id
				)
			};
			let capacity = view_ringbuffer::get_capacity(EncodedCatalogRow::view(&side.bytes));
			View::RingBuffer(RingBufferView {
				id,
				name,
				namespace,
				kind,
				columns,
				row_shape,
				primary_key,
				partition_by,
				capacity,
				sort,
			})
		}
		x if x == ViewStorageKind::Series as u8 => {
			let key_column = view::get_key_column(bytes).to_string();
			let key_kind_raw = view::get_key_kind(bytes);
			let precision_raw = view::get_precision(bytes);
			let key = SeriesKey::decode(key_kind_raw, precision_raw, key_column);
			let tag_raw = view::get_tag_id(bytes);
			let tag = if tag_raw == 0 {
				None
			} else {
				Some(SumTypeId(tag_raw))
			};
			View::Series(SeriesView {
				id,
				name,
				namespace,
				kind,
				columns,
				row_shape,
				primary_key,
				partition_by,
				key,
				tag,
				sort,
			})
		}
		x if x == ViewStorageKind::Queue as u8 => {
			let Some(side) = rx.get(&[ViewQueueKey::new(id).into()])?.pop().flatten() else {
				return_internal_error!(
					"view {:?} is a queue view but has no queue row. This indicates a corrupt catalog.",
					id
				)
			};
			View::Queue(QueueView {
				id,
				name,
				namespace,
				kind,
				columns,
				row_shape,
				primary_key,
				partition_by,
				queue: QueueId(view_queue::get_queue(EncodedCatalogRow::view(&side.bytes))),
				sort,
			})
		}

		_ => View::Table(TableView {
			id,
			name,
			namespace,
			kind,
			columns,
			row_shape,
			primary_key,
			partition_by,
			sort,
		}),
	})
}

#[cfg(test)]
mod tests;
