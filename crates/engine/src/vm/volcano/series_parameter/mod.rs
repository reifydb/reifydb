// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::Catalog;
use reifydb_core::interface::catalog::series::SeriesKey;
use reifydb_rql_compiler::nodes::{PartitionKey, SeriesBound};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		partition::{Partition, PartitionSpan, ScanPartitions},
	},
};

use crate::vm::volcano::partition_parameter::{
	choose_partition, choose_partitions,
	span::{ChosenSpan, choose_span},
};

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SeriesRange {
	pub partition: Option<Partition>,
	pub listed: Option<Vec<Partition>>,
	pub span: Option<PartitionSpan>,
	pub start: Option<u64>,
	pub end: Option<u64>,
	pub nothing: bool,
}

pub(crate) fn choose_series_range(
	starts: &[SeriesBound],
	ends: &[SeriesBound],
	partition_keys: Option<&[PartitionKey]>,
	key: &SeriesKey,
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
) -> Result<Option<SeriesRange>, ValueError> {
	let spanned = choose_held_span(partition_keys, catalog, txn, symbols)?;
	let start = last_start(starts, key, symbols);
	let end = first_end(ends, key, symbols);
	let range = SeriesRange {
		partition: None,
		listed: None,
		span: None,
		start,
		end,
		nothing: false,
	};
	if let Some(spanned) = spanned {
		return Ok(range.within_span(spanned));
	}
	let chosen = choose_held_partition(partition_keys, catalog, txn, symbols)?;
	let narrowed = range.within(chosen);
	Ok(narrowed)
}

impl SeriesRange {
	fn within(self, chosen: Option<ScanPartitions>) -> Option<Self> {
		match chosen {
			None => Some(self),
			Some(ScanPartitions::One(partition)) => Some(Self {
				partition: Some(partition),
				..self
			}),
			Some(ScanPartitions::Many(partitions)) => Some(Self {
				listed: Some(partitions),
				..self
			}),
			Some(ScanPartitions::Nothing) => Some(Self::nothing()),
			Some(ScanPartitions::All) => None,
		}
	}

	fn within_span(self, chosen: ChosenSpan) -> Option<Self> {
		match chosen {
			ChosenSpan::Within(span) => Some(Self {
				span: Some(span),
				..self
			}),
			ChosenSpan::Nothing => Some(Self::nothing()),
			ChosenSpan::All => None,
		}
	}

	fn nothing() -> Self {
		Self {
			partition: None,
			listed: None,
			span: None,
			start: None,
			end: None,
			nothing: true,
		}
	}
}

fn choose_held_span(
	partition_keys: Option<&[PartitionKey]>,
	catalog: &Catalog,
	rx: &mut Transaction<'_>,
	symbols: &SymbolTable,
) -> Result<Option<ChosenSpan>, ValueError> {
	let Some(keys) = partition_keys else {
		return Ok(None);
	};
	choose_span(keys, catalog, rx, symbols)
}

fn choose_held_partition(
	partition_keys: Option<&[PartitionKey]>,
	catalog: &Catalog,
	rx: &mut Transaction<'_>,
	symbols: &SymbolTable,
) -> Result<Option<ScanPartitions>, ValueError> {
	let Some(keys) = partition_keys else {
		return Ok(None);
	};
	match choose_partitions(keys, catalog, rx, symbols)? {
		Some(chosen) => Ok(Some(chosen)),
		None => choose_partition(keys, catalog, rx, symbols).map(Some),
	}
}

fn last_start(starts: &[SeriesBound], key: &SeriesKey, symbols: &SymbolTable) -> Option<u64> {
	let mut last = None;
	for bound in starts {
		raise_start(&mut last, bound, key, symbols);
	}
	last
}

fn raise_start(last: &mut Option<u64>, bound: &SeriesBound, key: &SeriesKey, symbols: &SymbolTable) {
	let start = resolve_series_bound(bound, key, symbols);
	let raised = start.max(*last);
	*last = raised;
}

fn first_end(ends: &[SeriesBound], key: &SeriesKey, symbols: &SymbolTable) -> Option<u64> {
	let mut first = None;
	for bound in ends {
		lower_end(&mut first, bound, key, symbols);
	}
	first
}

fn lower_end(first: &mut Option<u64>, bound: &SeriesBound, key: &SeriesKey, symbols: &SymbolTable) {
	let Some(last) = resolve_series_bound(bound, key, symbols) else {
		return;
	};
	let lowered = lower_past(*first, last);
	*first = lowered;
}

fn lower_past(first: Option<u64>, last: u64) -> Option<u64> {
	match (first, last.checked_add(1)) {
		(Some(first), Some(end)) => Some(first.min(end)),
		(first, end) => first.or(end),
	}
}

fn resolve_series_bound(bound: &SeriesBound, key: &SeriesKey, symbols: &SymbolTable) -> Option<u64> {
	let variable = match bound {
		SeriesBound::Constant(value) => return Some(*value),
		SeriesBound::Variable(variable) => variable,
	};
	let (value, _) = symbols.get(variable.name())?.as_scalar()?;
	let value = value.clone();
	let fits_key = match key {
		SeriesKey::DateTime {
			..
		} => matches!(value, Value::DateTime(_)),
		SeriesKey::Integer {
			..
		} => matches!(
			value,
			Value::Int8(_)
				| Value::Int16(_) | Value::Int32(_)
				| Value::Int64(_) | Value::Int128(_)
				| Value::Uint8(_) | Value::Uint16(_)
				| Value::Uint32(_) | Value::Uint64(_)
				| Value::Uint128(_)
		),
	};
	if !fits_key {
		return None;
	}
	key.key_to_u64(value)
}

#[cfg(test)]
mod tests;
