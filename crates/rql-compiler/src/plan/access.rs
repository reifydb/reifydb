// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::interface::{
	catalog::{column::Column, partition::PartitionColumn, view::ViewStorageKind},
	resolved::{buffer::ResolvedSeries, object::ResolvedObject},
};
use reifydb_rql_expression::Expression;
use reifydb_rql_plan::nodes::{
	ColumnBoundNode, PartitionKey, RingBufferScanNode, RowKey, SeriesBound, SeriesScanNode, TableScanNode,
	ViewScanNode,
	access::{PathKind, ScanSource},
};
use reifydb_value::{error::ValueError, value::partition::Partition};

use crate::plan::{
	logical::{
		column_bound::extract_column_bounds,
		partition_predicate::{extract_partition, range::scan_partition_keys},
		row_predicate::{RowPredicate, extract_row_predicate},
		series_predicate::{extract_series_bounds, extract_series_predicate},
	},
	physical::{
		FilterNode, PartitionParameterScanNode, PhysicalPlan, RowPointLookupNode, RowRangeScanNode,
		SeriesParameterScanNode,
	},
};

#[derive(Debug)]
pub struct PendingAccessNode {
	pub conditions: Vec<Expression>,
	pub scan: ScanSource,
	pub chosen: Box<PhysicalPlan>,
}

#[derive(Debug, Clone, PartialEq)]
pub struct SeriesAccess {
	pub key_range_start: Option<u64>,
	pub key_range_end: Option<u64>,
	pub variant_tag: Option<u8>,
	pub partition: Option<Partition>,
	pub partition_keys: Option<Vec<PartitionKey>>,
	pub column_bounds: Vec<ColumnBoundNode>,
	pub absorbed: Vec<Expression>,
	pub starts: Vec<SeriesBound>,
	pub ends: Vec<SeriesBound>,
	pub remaining: Vec<Expression>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum AccessPath {
	Scan,
	RowKeys(Vec<RowKey>),
	RowRange {
		start: RowKey,
		end: RowKey,
	},
	Partition(Partition),
	PartitionKeys(Vec<PartitionKey>),
	Series(SeriesAccess),
}

impl AccessPath {
	pub fn kind(&self) -> PathKind {
		match self {
			AccessPath::Scan => PathKind::Scan,
			AccessPath::RowKeys(_) => PathKind::RowKeys,
			AccessPath::RowRange {
				..
			} => PathKind::RowRange,
			AccessPath::Partition(_) => PathKind::Partition,
			AccessPath::PartitionKeys(_) => PathKind::PartitionKeys,
			AccessPath::Series(access) if access.has_parameters() => PathKind::SeriesParameter,
			AccessPath::Series(_) => PathKind::Series,
		}
	}
}

impl SeriesAccess {
	pub(crate) fn of(scan: &SeriesScanNode) -> Self {
		Self {
			key_range_start: scan.key_range_start,
			key_range_end: scan.key_range_end,
			variant_tag: scan.variant_tag,
			partition: scan.partition.clone(),
			partition_keys: None,
			column_bounds: scan.column_bounds.clone(),
			absorbed: scan.absorbed.clone(),
			starts: Vec::new(),
			ends: Vec::new(),
			remaining: Vec::new(),
		}
	}

	fn has_parameters(&self) -> bool {
		!self.starts.is_empty() || !self.ends.is_empty() || self.partition_keys.is_some()
	}

	fn is_bare_scan(&self) -> bool {
		self.remaining.is_empty() && !self.has_parameters()
	}
}

pub(crate) fn series_scan(source: ResolvedSeries) -> SeriesScanNode {
	SeriesScanNode {
		source,
		key_range_start: None,
		key_range_end: None,
		variant_tag: None,
		partition: None,
		column_bounds: Vec::new(),
		absorbed: Vec::new(),
	}
}

pub fn choose_access(conditions: &[Expression], scan: &ScanSource) -> Result<AccessPath, ValueError> {
	if let ScanSource::Series(source) = scan {
		let mut access = SeriesAccess::of(&series_scan(source.clone()));
		for condition in conditions {
			access = if access.is_bare_scan() {
				narrow_series(source, access, condition)?
			} else {
				access.remaining.push(condition.clone());
				access
			};
		}
		return Ok(AccessPath::Series(access));
	}
	let [condition] = conditions else {
		panic!("only a series scan collects more than one condition, got {}", conditions.len());
	};
	match scan {
		ScanSource::Table(source) => {
			let def = source.def();
			choose(condition, &def.columns, &def.partition_by, true)
		}
		ScanSource::View(source) => {
			let def = source.def();
			let has_rows = def.sort().is_empty() && def.storage_kind() != ViewStorageKind::Series;
			choose(condition, def.columns(), def.partition_by(), has_rows)
		}
		ScanSource::RingBuffer(source) => {
			let def = source.def();
			choose(condition, &def.columns, &def.partition_by, true)
		}
		ScanSource::Series(_) => unreachable!("a series scan is handled above"),
	}
}

fn choose(
	condition: &Expression,
	columns: &[Column],
	partition_by: &[PartitionColumn],
	has_rows: bool,
) -> Result<AccessPath, ValueError> {
	if partition_by.is_empty() {
		return Ok(match extract_row_predicate(condition).filter(|_| has_rows) {
			Some(RowPredicate::Keys(keys)) => AccessPath::RowKeys(keys),
			Some(RowPredicate::Range {
				start,
				end,
			}) => AccessPath::RowRange {
				start,
				end,
			},
			None => AccessPath::Scan,
		});
	}
	if let Some(partition) = extract_partition(condition, columns, partition_by) {
		return Ok(AccessPath::Partition(partition));
	}
	Ok(match scan_partition_keys(condition, columns, partition_by)? {
		Some(keys) => AccessPath::PartitionKeys(keys),
		None => AccessPath::Scan,
	})
}

pub(crate) fn narrow_series(
	source: &ResolvedSeries,
	mut access: SeriesAccess,
	condition: &Expression,
) -> Result<SeriesAccess, ValueError> {
	let def = source.def();
	access.column_bounds.extend(extract_column_bounds(condition, &def.columns));
	let partitioned = !def.partition_by.is_empty();
	let partition = extract_partition(condition, &def.columns, &def.partition_by);

	if partition.is_none()
		&& let Some(partition_keys) = scan_partition_keys(condition, &def.columns, &def.partition_by)?
	{
		if def.tag.is_none() {
			(access.starts, access.ends) = extract_series_bounds(condition, def.key.column());
		}
		access.partition_keys = Some(partition_keys);
		access.remaining = vec![condition.clone()];
		return Ok(access);
	}

	let reads_all_partitions = partitioned && partition.is_none();
	let pushable = extract_series_predicate(condition, def).filter(|predicate| {
		let is_other_tag = |tag| predicate.variant_tag.is_some_and(|other| other != tag);
		!reads_all_partitions
			&& !access.variant_tag.is_some_and(is_other_tag)
			&& (def.tag.is_none()
				|| predicate.variant_tag.is_some()
				|| (predicate.key_start.is_none() && predicate.key_end.is_none()))
	});
	let ranged = !reads_all_partitions
		&& (def.tag.is_none() || pushable.as_ref().is_some_and(|predicate| predicate.variant_tag.is_some()));
	if ranged {
		let (starts, ends) = extract_series_bounds(condition, def.key.column());
		let variable = |bound: &SeriesBound| matches!(bound, SeriesBound::Variable(_));
		access.starts = starts.into_iter().filter(variable).collect();
		access.ends = ends.into_iter().filter(variable).collect();
	}
	access.partition = partition.or(access.partition);
	access.remaining = match pushable {
		Some(predicate) => {
			access.key_range_start = predicate.key_start.max(access.key_range_start);
			access.key_range_end = [predicate.key_end, access.key_range_end].into_iter().flatten().min();
			access.variant_tag = predicate.variant_tag.or(access.variant_tag);
			access.absorbed.push(condition.clone());
			predicate.remaining
		}
		None => vec![condition.clone()],
	};
	Ok(access)
}

pub(crate) fn access_plan(scan: ScanSource, path: AccessPath, conditions: Vec<Expression>) -> PhysicalPlan {
	match path {
		AccessPath::Scan => filtered(conditions, whole_scan(scan, None)),
		AccessPath::RowKeys(keys) => PhysicalPlan::RowPointLookup(RowPointLookupNode {
			source: row_source(&scan),
			keys,
			fallback: Box::new(filtered(conditions, whole_scan(scan, None))),
		}),
		AccessPath::RowRange {
			start,
			end,
		} => PhysicalPlan::RowRangeScan(RowRangeScanNode {
			source: row_source(&scan),
			start,
			end,
			fallback: Box::new(filtered(conditions, whole_scan(scan, None))),
		}),
		AccessPath::Partition(partition) => filtered(conditions, whole_scan(scan, Some(partition))),
		AccessPath::PartitionKeys(keys) => filtered(
			conditions,
			PhysicalPlan::PartitionParameterScan(PartitionParameterScanNode {
				keys,
				scan: Box::new(whole_scan(scan, None)),
			}),
		),
		AccessPath::Series(access) => {
			let ScanSource::Series(source) = scan else {
				panic!("a series path was chosen for a source that is no series");
			};
			series_plan(source, access)
		}
	}
}

pub(crate) fn series_plan(source: ResolvedSeries, access: SeriesAccess) -> PhysicalPlan {
	let has_parameters = access.has_parameters();
	let scan = PhysicalPlan::SeriesScan(SeriesScanNode {
		source,
		key_range_start: access.key_range_start,
		key_range_end: access.key_range_end,
		variant_tag: access.variant_tag,
		partition: access.partition,
		column_bounds: access.column_bounds,
		absorbed: access.absorbed,
	});
	let scan = if has_parameters {
		PhysicalPlan::SeriesParameterScan(SeriesParameterScanNode {
			starts: access.starts,
			ends: access.ends,
			partition_keys: access.partition_keys,
			scan: Box::new(scan),
		})
	} else {
		scan
	};
	if access.remaining.is_empty() {
		scan
	} else {
		filtered(access.remaining, scan)
	}
}

fn filtered(conditions: Vec<Expression>, input: PhysicalPlan) -> PhysicalPlan {
	PhysicalPlan::Filter(FilterNode {
		conditions,
		input: Box::new(input),
	})
}

fn whole_scan(scan: ScanSource, partition: Option<Partition>) -> PhysicalPlan {
	match scan {
		ScanSource::Table(source) => PhysicalPlan::TableScan(TableScanNode {
			source,
			partition,
		}),
		ScanSource::View(source) => PhysicalPlan::ViewScan(ViewScanNode {
			source,
			partition,
		}),
		ScanSource::RingBuffer(source) => PhysicalPlan::RingBufferScan(RingBufferScanNode {
			source,
			partition,
		}),
		ScanSource::Series(source) => PhysicalPlan::SeriesScan(SeriesScanNode {
			partition,
			..series_scan(source)
		}),
	}
}

fn row_source(scan: &ScanSource) -> ResolvedObject {
	match scan {
		ScanSource::Table(source) => ResolvedObject::Table(source.clone()),
		ScanSource::View(source) => ResolvedObject::View(source.clone()),
		ScanSource::RingBuffer(source) => ResolvedObject::RingBuffer(source.clone()),
		ScanSource::Series(_) => panic!("a series has no row numbers to look up"),
	}
}
