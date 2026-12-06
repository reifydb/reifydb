// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	interface::catalog::series::SeriesKey,
	value::batch::scalar::{is_scalar, scalar_value},
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_rql::nodes::{PartitionKey, SeriesBound};
use reifydb_transaction::transaction::{ScanLayout, Transaction};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		partition::{Partition, ScanPartitions},
	},
};

use crate::vm::volcano::partition_parameter::choose_partition;

#[derive(Debug, Clone, PartialEq)]
pub(crate) struct SeriesRange {
	pub partition: Option<Partition>,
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
	if txn.layout() == ScanLayout::Column {
		return Ok(None);
	}
	let partition = match partition_keys {
		Some(keys) => match choose_partition(keys, catalog, txn, symbols)? {
			ScanPartitions::One(partition) => Some(partition),
			ScanPartitions::Nothing => {
				return Ok(Some(SeriesRange {
					partition: None,
					start: None,
					end: None,
					nothing: true,
				}));
			}
			ScanPartitions::All | ScanPartitions::Many(_) => return Ok(None),
		},
		None => None,
	};
	let start = starts.iter().filter_map(|bound| resolve_series_bound(bound, key, symbols)).max();
	let end = ends
		.iter()
		.filter_map(|bound| resolve_series_bound(bound, key, symbols).and_then(|value| value.checked_add(1)))
		.min();
	Ok(Some(SeriesRange {
		partition,
		start,
		end,
		nothing: false,
	}))
}

fn resolve_series_bound(bound: &SeriesBound, key: &SeriesKey, symbols: &SymbolTable) -> Option<u64> {
	let variable = match bound {
		SeriesBound::Constant(value) => return Some(*value),
		SeriesBound::Variable(variable) => variable,
	};
	let Some(Variable::Columns {
		batch,
	}) = symbols.get(variable.name())
	else {
		return None;
	};
	if !is_scalar(batch) {
		return None;
	}
	let value = scalar_value(batch).ok()?;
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
