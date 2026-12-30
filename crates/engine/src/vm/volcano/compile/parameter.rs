// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_model::interface::catalog::view::ViewStorageKind;
use reifydb_rql_plan::{
	nodes::{
		PartitionParameterScanNode as RqlPartitionParameterScanNode,
		RingBufferScanNode as RqlRingBufferScanNode, RowPointLookupNode as RqlRowPointLookupNode,
		RowRangeScanNode as RqlRowRangeScanNode, SeriesParameterScanNode as RqlSeriesParameterScanNode,
		SeriesScanNode as RqlSeriesScanNode, TableScanNode as RqlTableScanNode,
		ViewScanNode as RqlViewScanNode,
	},
	query::QueryPlan as RqlQueryPlan,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::partition::{Partition, PartitionSpan, ScanPartitions},
};

use super::{Mode, compile_in, extract_source_name_from_query};
#[cfg(feature = "column")]
use crate::vm::volcano::scan::column_prune::resolve_column_bounds;
use crate::vm::volcano::{
	partition_parameter::{
		choose_partition, choose_partitions,
		span::{ChosenSpan, choose_span},
	},
	query::{QueryContext, QueryNode},
	row_lookup::{point::RowPointLookupNode, range::RowRangeScanNode, resolve_row_keys, resolve_row_range},
	scan::{
		partition_list::PartitionListNode, ringbuffer::RingBufferScan, series::SeriesScanNode,
		series_tiered::TieredSeriesScanNode, table::TableScanNode, view::ViewScanNode,
	},
	series_parameter::{SeriesRange, choose_series_range},
};

pub(crate) fn compile_partition_parameter_scan(
	node: RqlPartitionParameterScanNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let chosen = match booked(mode, || choose_scan_span(&node, rx, &context)) {
		Some(ChosenSpan::Within(span)) => {
			if let Mode::Analyze(recorder) = mode {
				recorder.book_span();
			}
			return compile_within(*node.scan, span, context, rx, mode);
		}
		Some(ChosenSpan::Nothing) => ScanPartitions::Nothing,
		Some(ChosenSpan::All) => ScanPartitions::All,
		None => booked(mode, || choose_scan_partitions(&node, rx, &context)),
	};
	let chosen = match chosen {
		ScanPartitions::Many(partitions) if partitions.is_empty() => ScanPartitions::Nothing,
		chosen => chosen,
	};
	let scan = pin_partition(*node.scan, &chosen);
	match (scan, chosen) {
		(RqlQueryPlan::TableScan(scan), ScanPartitions::Many(partitions)) => {
			compile_many_partitions(scan, partitions, context, rx)
		}
		(
			scan @ (RqlQueryPlan::RingBufferScan(_) | RqlQueryPlan::ViewScan(_)),
			ScanPartitions::Many(partitions),
		) => compile_listed(scan, partitions, context, rx, mode),
		(RqlQueryPlan::RingBufferScan(scan), ScanPartitions::Nothing) => {
			compile_exhausted_ringbuffer(scan, context, rx)
		}
		(RqlQueryPlan::TableScan(scan), ScanPartitions::Nothing) => compile_exhausted_table(scan, context, rx),
		(RqlQueryPlan::ViewScan(scan), ScanPartitions::Nothing) => compile_exhausted_view(scan, context, rx),
		(scan, _) => compile_in(scan, rx, context, mode),
	}
}

fn booked<T>(mode: Mode<'_>, choose: impl FnOnce() -> T) -> T {
	let Mode::Analyze(recorder) = mode else {
		return choose();
	};
	let before = recorder.snapshot();
	let chosen = choose();
	recorder.book_compile(recorder.snapshot() - before);
	chosen
}

fn choose_scan_span(
	node: &RqlPartitionParameterScanNode,
	rx: &mut Transaction<'_>,
	context: &QueryContext,
) -> Option<ChosenSpan> {
	choose_span(&node.keys, &context.services.catalog, rx, &context.symbols).unwrap_or_else(|error| {
		let source = extract_source_name_from_query(&node.scan)
			.map_or_else(String::new, |name| name.text().to_string());
		panic!("partition key lookup failed for '{source}': {error}")
	})
}

fn compile_within(
	scan: RqlQueryPlan,
	span: PartitionSpan,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	match scan {
		RqlQueryPlan::TableScan(node) => {
			Ok(Box::new(TableScanNode::new(node.source.clone(), None, context, rx)?.within(span)))
		}
		RqlQueryPlan::RingBufferScan(node) => {
			Ok(Box::new(RingBufferScan::new(node.source.clone(), None, context, rx)?.within(span)))
		}
		RqlQueryPlan::ViewScan(node) => match node.source.def().storage_kind() {
			ViewStorageKind::RingBuffer => Ok(Box::new(
				RingBufferScan::for_view(node.source.clone(), None, context, rx)?.within(span),
			)),
			_ => Ok(Box::new(ViewScanNode::new(node.source.clone(), None, context, rx)?.within(span))),
		},
		scan => compile_in(scan, rx, context, mode),
	}
}

fn choose_scan_partitions(
	node: &RqlPartitionParameterScanNode,
	rx: &mut Transaction<'_>,
	context: &QueryContext,
) -> ScanPartitions {
	let source =
		extract_source_name_from_query(&node.scan).map_or_else(String::new, |name| name.text().to_string());
	let catalog = &context.services.catalog;
	choose_partitions(&node.keys, catalog, rx, &context.symbols)
		.and_then(|many| match many {
			Some(chosen) => Ok(chosen),
			None => choose_partition(&node.keys, catalog, rx, &context.symbols),
		})
		.unwrap_or_else(|error| panic!("partition key lookup failed for '{source}': {error}"))
}

fn pin_partition(scan: RqlQueryPlan, chosen: &ScanPartitions) -> RqlQueryPlan {
	let ScanPartitions::One(partition) = chosen else {
		return scan;
	};
	let partition: Option<Partition> = Some(partition.clone());
	match scan {
		RqlQueryPlan::TableScan(node) => RqlQueryPlan::TableScan(RqlTableScanNode {
			partition,
			..node
		}),
		RqlQueryPlan::ViewScan(node) => RqlQueryPlan::ViewScan(RqlViewScanNode {
			partition,
			..node
		}),
		RqlQueryPlan::RingBufferScan(node) => RqlQueryPlan::RingBufferScan(RqlRingBufferScanNode {
			partition,
			..node
		}),
		other => other,
	}
}

fn compile_listed(
	scan: RqlQueryPlan,
	mut partitions: Vec<Partition>,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	if matches!(scan, RqlQueryPlan::RingBufferScan(_)) {
		partitions.reverse();
	}
	let plans = partitions
		.into_iter()
		.map(|partition| pin_partition(scan.clone(), &ScanPartitions::One(partition)))
		.collect();
	Ok(Box::new(PartitionListNode::new(plans, context, rx, mode)?))
}

fn compile_many_partitions(
	node: RqlTableScanNode,
	partitions: Vec<Partition>,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(TableScanNode::with_partitions(node.source.clone(), partitions, context, rx)?))
}

fn compile_exhausted_ringbuffer(
	node: RqlRingBufferScanNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(RingBufferScan::new(node.source.clone(), None, context, rx)?.exhausted()))
}

fn compile_exhausted_table(
	node: RqlTableScanNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	Ok(Box::new(TableScanNode::new(node.source.clone(), None, context, rx)?.exhausted()))
}

fn compile_exhausted_view(
	node: RqlViewScanNode,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	match node.source.def().storage_kind() {
		ViewStorageKind::RingBuffer => {
			Ok(Box::new(RingBufferScan::for_view(node.source.clone(), None, context, rx)?.exhausted()))
		}
		_ => Ok(Box::new(ViewScanNode::new(node.source.clone(), None, context, rx)?.exhausted())),
	}
}

pub(crate) fn compile_series_parameter_scan(
	node: RqlSeriesParameterScanNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let range = booked(mode, || choose_scan_range(&node, rx, &context));
	let scan = narrow_series(*node.scan, &range);
	match (scan, range) {
		(RqlQueryPlan::SeriesScan(scan), Some(range)) if range.nothing => {
			compile_exhausted_series(scan, context)
		}
		(
			RqlQueryPlan::SeriesScan(scan),
			Some(SeriesRange {
				listed: Some(partitions),
				..
			}),
		) if partitions.is_empty() => compile_exhausted_series(scan, context),
		(
			scan @ RqlQueryPlan::SeriesScan(_),
			Some(
				range @ SeriesRange {
					listed: Some(_),
					..
				},
			),
		) => compile_listed_series(scan, range, context, rx, mode),
		(
			RqlQueryPlan::SeriesScan(scan),
			Some(SeriesRange {
				span: Some(span),
				..
			}),
		) => {
			if let Mode::Analyze(recorder) = mode {
				recorder.book_span();
			}
			compile_series_within(scan, span, context)
		}
		(scan, _) => compile_in(scan, rx, context, mode),
	}
}

fn choose_scan_range(
	node: &RqlSeriesParameterScanNode,
	rx: &mut Transaction<'_>,
	context: &QueryContext,
) -> Option<SeriesRange> {
	let RqlQueryPlan::SeriesScan(scan) = node.scan.as_ref() else {
		return None;
	};
	let series = scan.source.def();
	choose_series_range(
		&node.starts,
		&node.ends,
		node.partition_keys.as_deref(),
		&series.key,
		&context.services.catalog,
		rx,
		&context.symbols,
	)
	.unwrap_or_else(|error| panic!("partition key lookup failed for '{}': {error}", series.name))
}

fn narrow_series(scan: RqlQueryPlan, range: &Option<SeriesRange>) -> RqlQueryPlan {
	match (scan, range) {
		(scan, Some(range)) if range.nothing => scan,
		(RqlQueryPlan::SeriesScan(node), Some(range)) => RqlQueryPlan::SeriesScan(RqlSeriesScanNode {
			key_range_start: node.key_range_start.max(range.start),
			key_range_end: match (node.key_range_end, range.end) {
				(Some(planned), Some(end)) => Some(planned.min(end)),
				(planned, end) => planned.or(end),
			},
			partition: range.partition.clone().or(node.partition),
			..node
		}),
		(scan, _) => scan,
	}
}

fn compile_listed_series(
	scan: RqlQueryPlan,
	range: SeriesRange,
	context: Arc<QueryContext>,
	rx: &mut Transaction<'_>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let partitions = range.listed.clone().unwrap_or_default();
	let plans = partitions
		.into_iter()
		.map(|partition| {
			let one = SeriesRange {
				partition: Some(partition),
				listed: None,
				..range.clone()
			};
			narrow_series(scan.clone(), &Some(one))
		})
		.collect();
	Ok(Box::new(PartitionListNode::new(plans, context, rx, mode)?))
}

fn compile_series_within(
	node: RqlSeriesScanNode,
	span: PartitionSpan,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	#[cfg(feature = "column")]
	let bounds = resolve_column_bounds(&node.column_bounds, &context.symbols);
	let scan = SeriesScanNode::new(
		node.source.clone(),
		node.key_range_start,
		node.key_range_end,
		node.variant_tag,
		None,
		context,
	)?;
	#[cfg(feature = "column")]
	let scan = scan.with_bounds(bounds);
	Ok(Box::new(TieredSeriesScanNode::new(scan.within(span))))
}

fn compile_exhausted_series(
	node: RqlSeriesScanNode,
	context: Arc<QueryContext>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	let scan = SeriesScanNode::new(
		node.source.clone(),
		node.key_range_start,
		node.key_range_end,
		node.variant_tag,
		None,
		context,
	)?;
	Ok(Box::new(scan.exhausted()))
}

pub(crate) fn compile_row_point_lookup(
	node: RqlRowPointLookupNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	match resolve_row_keys(&node.keys, &context.symbols) {
		Some(row_numbers) => Ok(Box::new(RowPointLookupNode::new(node.source, row_numbers, context, rx)?)),
		None => compile_in(*node.fallback, rx, context, mode),
	}
}

pub(crate) fn compile_row_range_scan(
	node: RqlRowRangeScanNode,
	rx: &mut Transaction<'_>,
	context: Arc<QueryContext>,
	mode: Mode<'_>,
) -> Result<Box<dyn QueryNode>, ValueError> {
	match resolve_row_range(&node.start, &node.end, &context.symbols) {
		Some((start, end)) => Ok(Box::new(RowRangeScanNode::new(node.source, start, end, context, rx)?)),
		None => compile_in(*node.fallback, rx, context, mode),
	}
}
