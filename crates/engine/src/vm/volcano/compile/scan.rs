// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::interface::catalog::{id::index::IndexId, view::ViewStorageKind};
use reifydb_rql_plan::nodes::{
	DictionaryScanNode as RqlDictionaryScanNode, IndexScanNode as RqlIndexScanNode,
	QueueScanNode as RqlQueueScanNode, RemoteScanNode as RqlRemoteScanNode,
	RingBufferScanNode as RqlRingBufferScanNode, RowListLookupNode as RqlRowListLookupNode,
	RowPointLookupNode as RqlRowPointLookupNode, RowRangeScanNode as RqlRowRangeScanNode,
	SeriesScanNode as RqlSeriesScanNode, TableScanNode as RqlTableScanNode, ViewScanNode as RqlViewScanNode,
};
use reifydb_rql_syntax::print::printer::print_mapped;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use super::Mode;
#[cfg(feature = "column")]
use crate::vm::volcano::scan::column_prune::resolve_column_bounds;
use crate::vm::volcano::{
	query::{QueryContext, QueryNode},
	row_lookup::{list::RowListLookupNode, point::RowPointLookupNode, range::RowRangeScanNode},
	scan::{
		dictionary::DictionaryScanNode, index::IndexScanNode, queue::QueueScan, remote::RemoteFetchNode,
		ringbuffer::RingBufferScan, series::SeriesScanNode, series_tiered::TieredSeriesScanNode,
		table::TableScanNode, view::ViewScanNode,
	},
};

pub(crate) fn compile_table_scan(
	node: RqlTableScanNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(TableScanNode::new(node.source.clone(), node.partition, context, rx)?))
}

pub(crate) fn compile_view_scan(
	node: RqlViewScanNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	match node.source.def().storage_kind() {
		ViewStorageKind::RingBuffer => {
			Ok(Box::new(RingBufferScan::for_view(node.source.clone(), node.partition, context, rx)?))
		}
		_ => Ok(Box::new(ViewScanNode::new(node.source.clone(), node.partition, context, rx)?)),
	}
}

pub(crate) fn compile_ringbuffer_scan(
	node: RqlRingBufferScanNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(RingBufferScan::new(node.source.clone(), node.partition, context, rx)?))
}

pub(crate) fn compile_queue_scan(
	node: RqlQueueScanNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(QueueScan::new(node.source.clone(), context, rx)?))
}

pub(crate) fn compile_dictionary_scan(
	node: RqlDictionaryScanNode,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(DictionaryScanNode::new(node.source.clone(), context)?))
}

pub(crate) fn compile_series_scan(
	node: RqlSeriesScanNode,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	#[cfg(feature = "column")]
	let bounds = resolve_column_bounds(&node.column_bounds, &context.symbols);
	let scan = SeriesScanNode::new(
		node.source.clone(),
		node.key_range_start,
		node.key_range_end,
		node.variant_tag,
		node.partition,
		context,
	)?;
	#[cfg(feature = "column")]
	let scan = scan.with_bounds(bounds);
	Ok(Box::new(TieredSeriesScanNode::new(scan)))
}

pub(crate) fn compile_index_scan(
	node: RqlIndexScanNode,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let table = node.source.def().clone();
	let Some(primary_key) = table.primary_key.clone() else {
		unimplemented!()
	};
	Ok(Box::new(IndexScanNode::new(table, IndexId::primary(primary_key.id), context)?))
}

pub(crate) fn compile_remote_scan(
	node: RqlRemoteScanNode,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	if let Mode::Type(typing) = mode {
		return Err(typing.refuse("a remote source"));
	}
	let (remote_rql, map) = print_mapped(&node.query)?;
	Ok(Box::new(RemoteFetchNode::new(node.address, node.token, remote_rql, map, node.variables, &context)?))
}

pub(crate) fn compile_row_point_lookup(
	node: RqlRowPointLookupNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(RowPointLookupNode::new(node.source, node.row_number, context, rx)?))
}

pub(crate) fn compile_row_list_lookup(
	node: RqlRowListLookupNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(RowListLookupNode::new(node.source, node.row_numbers, context, rx)?))
}

pub(crate) fn compile_row_range_scan(
	node: RqlRowRangeScanNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(RowRangeScanNode::new(node.source, node.start, node.end, context, rx)?))
}
