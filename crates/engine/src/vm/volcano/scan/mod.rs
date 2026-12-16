// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeSet, sync::Arc};

use reifydb_core::{
	interface::{
		catalog::{
			id::object::{NamespaceId, ViewId},
			object::ObjectId,
			view::ViewKind,
		},
		resolved::view::ResolvedView,
		store::MultiVersionRow,
	},
	internal_err,
	key::{
		any::TaggedKey,
		row::{StorageRowKey, partitioned::StoragePartitionedRowKey},
	},
};
use reifydb_flow::analyzer::FlowGraphAnalyzer;
use reifydb_transaction::{error::TransactionError, transaction::Transaction};
use reifydb_value::{
	error::ValueError,
	value::{partition::PartitionSpan, system_columns::SystemColumn},
};

use crate::vm::services::Services;

#[cfg(feature = "column")]
pub mod column_block_sequence;
#[cfg(feature = "column")]
pub mod column_decode;
#[cfg(feature = "column")]
pub mod column_encode;
#[cfg(feature = "column")]
pub mod column_prune;
#[cfg(feature = "column")]
pub mod column_sealed;
#[cfg(feature = "column")]
pub(crate) mod column_stream;
pub mod dictionary;
pub mod index;
mod merge;
pub(crate) mod partition_list;
pub mod queue;
pub mod remote;
mod ring_merge;
pub mod ringbuffer;
pub mod series;
pub mod series_tiered;
pub(crate) mod stored;
pub mod table;
pub mod view;
pub mod vtable;

pub(crate) fn scan_detail(name: String, span: Option<&PartitionSpan>) -> String {
	match span {
		Some(span) => format!("{name} span={span:?}"),
		None => name,
	}
}

pub(crate) fn source_system_columns(
	partitioned: bool,
	timed: bool,
	versioned: bool,
	sequenced: bool,
) -> Vec<SystemColumn> {
	SystemColumn::ALL
		.into_iter()
		.filter(|column| match column {
			SystemColumn::Partitions => partitioned,
			SystemColumn::Time => timed,
			SystemColumn::CommitVersion => versioned,
			SystemColumn::Sequence => sequenced,
			SystemColumn::RowNumbers | SystemColumn::CreatedAt | SystemColumn::UpdatedAt => true,
		})
		.collect()
}

pub(crate) fn storage_row(row: MultiVersionRow<TaggedKey>) -> Result<MultiVersionRow<StorageRowKey>, ValueError> {
	match row.key {
		TaggedKey::Row(key) => Ok(MultiVersionRow {
			key: StorageRowKey::new(key.row),
			bytes: row.bytes,
			version: row.version,
		}),
		key => internal_err!("a row scan range yielded a non-row key {:?}", key),
	}
}

pub(crate) fn storage_partitioned_row(
	row: MultiVersionRow<TaggedKey>,
) -> Result<MultiVersionRow<StoragePartitionedRowKey>, ValueError> {
	match row.key {
		TaggedKey::PartitionedRow(key) => Ok(MultiVersionRow {
			key: key.into(),
			bytes: row.bytes,
			version: row.version,
		}),
		key => internal_err!("a partitioned row scan range yielded a non-partitioned-row key {:?}", key),
	}
}

pub(crate) fn guard_view_read(
	view: &ResolvedView,
	rx: &mut Transaction<'_>,
	services: &Services,
) -> Result<(), ValueError> {
	if view.def().kind() == ViewKind::Transactional {
		return Ok(());
	}
	if !rx.has_unprocessed_flow_changes() {
		return Ok(());
	}
	let Some(upstream) = resolve_upstream(services, rx, view)? else {
		return Ok(());
	};
	let offending = list_offending(rx, &upstream);
	if offending.is_empty() {
		return Ok(());
	}
	let upstream = resolve_object_names(services, rx, &offending);
	refuse_pending_changes(view, upstream)
}

fn resolve_upstream(
	services: &Services,
	rx: &mut Transaction<'_>,
	view: &ResolvedView,
) -> Result<Option<Arc<BTreeSet<ObjectId>>>, ValueError> {
	let view = view.def();
	let view = view.id();
	let known = services.view_lineage.upstream_of(view);
	if known.is_some() {
		return Ok(known);
	}
	let found = upstream_from_catalog(services, rx, view)?;
	let found = found.map(Arc::new);
	Ok(found)
}

fn list_offending(rx: &Transaction<'_>, upstream: &BTreeSet<ObjectId>) -> Vec<ObjectId> {
	rx.unprocessed_flow_change_objects().into_iter().filter(|object| upstream.contains(object)).collect()
}

fn refuse_pending_changes(view: &ResolvedView, upstream: Vec<String>) -> Result<(), ValueError> {
	Err(TransactionError::ViewPendingUpstreamChanges {
		view: view.fully_qualified_name(),
		upstream,
		fragment: view.identifier().clone(),
	}
	.into())
}

fn upstream_from_catalog(
	services: &Services,
	rx: &mut Transaction<'_>,
	view: ViewId,
) -> Result<Option<BTreeSet<ObjectId>>, ValueError> {
	let mut dags = Vec::new();
	for flow in services.catalog.list_flows_all(rx)? {
		dags.push(services.catalog.get_flow_dag(rx, flow.id)?);
	}
	let mut analyzer = FlowGraphAnalyzer::new();
	analyzer.add_all(dags);
	Ok(analyzer.get_dependency_graph().upstream_closure().remove(&view))
}

fn resolve_object_names(services: &Services, rx: &mut Transaction<'_>, objects: &[ObjectId]) -> Vec<String> {
	let catalog = &services.catalog;
	objects.iter()
		.map(|object| {
			let named = match object {
				ObjectId::Table(id) => catalog
					.find_table(rx, *id)
					.ok()
					.flatten()
					.map(|def| ("table", def.namespace, def.name)),
				ObjectId::View(id) => catalog
					.find_view(rx, *id)
					.ok()
					.flatten()
					.map(|def| ("view", def.namespace(), def.name().to_string())),
				ObjectId::RingBuffer(id) => catalog
					.find_ringbuffer(rx, *id)
					.ok()
					.flatten()
					.map(|def| ("ring buffer", def.namespace, def.name)),
				ObjectId::Series(id) => catalog
					.find_series(rx, *id)
					.ok()
					.flatten()
					.map(|def| ("series", def.namespace, def.name)),
				ObjectId::Dictionary(id) => catalog
					.find_dictionary(rx, *id)
					.ok()
					.flatten()
					.map(|def| ("dictionary", def.namespace, def.name)),
				ObjectId::Queue(id) => catalog
					.find_queue(rx, *id)
					.ok()
					.flatten()
					.map(|def| ("queue", def.namespace, def.name)),
				ObjectId::TableVirtual(_) => None,
			};
			match named {
				Some((kind, namespace, name)) => {
					format!("{} '{}'", kind, qualify(services, rx, namespace, &name))
				}
				None => format!("object {}", object),
			}
		})
		.collect()
}

fn qualify(services: &Services, rx: &mut Transaction<'_>, namespace: NamespaceId, name: &str) -> String {
	match services.catalog.find_namespace(rx, namespace) {
		Ok(Some(namespace)) => format!("{}::{}", namespace.name(), name),
		_ => name.to_string(),
	}
}
