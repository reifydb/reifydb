// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_catalog_api::catalog::Catalog;
use reifydb_model::partition::partition_of_exact_values;
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_rql_plan::nodes::PartitionKey;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		partition::{Partition, PartitionSpan},
	},
};

use super::{in_values, lookup, resolve_partition_key};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum ChosenSpan {
	All,
	Nothing,
	Within(PartitionSpan),
}

pub(crate) fn choose_span(
	keys: &[PartitionKey],
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
) -> Result<Option<ChosenSpan>, ValueError> {
	let [PartitionKey::Prefix(keys)] = keys else {
		return Ok(None);
	};
	let mut leading = Vec::with_capacity(keys.len());
	let mut lower = Bound::Unbounded;
	let mut upper = Bound::Unbounded;
	for key in keys {
		if let PartitionKey::Range {
			start,
			end,
		} = key
		{
			lower = resolve_bound(start, symbols);
			upper = resolve_bound(end, symbols);
			break;
		}
		match candidates(key, catalog, txn, symbols)? {
			Some(values) if values.is_empty() => return Ok(Some(ChosenSpan::Nothing)),
			Some(values) => leading.push(values),
			None => break,
		}
	}
	if leading.is_empty() && matches!((&lower, &upper), (Bound::Unbounded, Bound::Unbounded)) {
		return Ok(Some(ChosenSpan::All));
	}
	let mut covered: Option<PartitionSpan> = None;
	for prefix in combinations(&leading) {
		if let Some(span) = span_of(&prefix, &lower, &upper)? {
			covered = Some(match covered {
				Some(held) => held.cover(span),
				None => span,
			});
		}
	}
	Ok(Some(covered.map_or(ChosenSpan::Nothing, ChosenSpan::Within)))
}

fn candidates(
	key: &PartitionKey,
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
) -> Result<Option<Vec<Value>>, ValueError> {
	match key {
		PartitionKey::Constant(_)
		| PartitionKey::Variable {
			..
		} => Ok(resolve_partition_key(key, symbols).map(|value| vec![value])),
		PartitionKey::In(_)
		| PartitionKey::InList {
			..
		} => Ok(in_values(key, symbols)),
		PartitionKey::Dictionary {
			dictionary,
			key,
		} => {
			let Some(values) = candidates(key, catalog, txn, symbols)? else {
				return Ok(None);
			};
			let found = lookup(catalog, txn, *dictionary, values)?;
			Ok(Some(found.into_iter().flatten().collect()))
		}
		PartitionKey::Range {
			..
		}
		| PartitionKey::Prefix(_) => Ok(None),
	}
}

fn resolve_bound(bound: &Bound<Box<PartitionKey>>, symbols: &SymbolTable) -> Bound<Value> {
	match bound {
		Bound::Included(key) => resolve_partition_key(key, symbols).map_or(Bound::Unbounded, Bound::Included),
		Bound::Excluded(key) => resolve_partition_key(key, symbols).map_or(Bound::Unbounded, Bound::Excluded),
		Bound::Unbounded => Bound::Unbounded,
	}
}

fn combinations(leading: &[Vec<Value>]) -> Vec<Vec<Value>> {
	let mut prefixes = vec![Vec::new()];
	for values in leading {
		prefixes = prefixes
			.into_iter()
			.flat_map(|prefix| {
				values.iter().map(move |value| {
					let mut extended = prefix.clone();
					extended.push(value.clone());
					extended
				})
			})
			.collect();
	}
	prefixes
}

fn span_of(prefix: &[Value], lower: &Bound<Value>, upper: &Bound<Value>) -> Result<Option<PartitionSpan>, ValueError> {
	let mut span = PartitionSpan::prefixed(&partition_of_exact_values(prefix)?);
	match lower {
		Bound::Included(value) => narrow_end(&mut span, encoded_at(prefix, value)?.prefix_end()),
		Bound::Excluded(value) => narrow_end(&mut span, Some(encoded_at(prefix, value)?)),
		Bound::Unbounded => {}
	}
	match upper {
		Bound::Included(value) => raise_start(&mut span, encoded_at(prefix, value)?),
		Bound::Excluded(value) => match encoded_at(prefix, value)?.prefix_end() {
			Some(past) => raise_start(&mut span, past),
			None => return Ok(None),
		},
		Bound::Unbounded => {}
	}
	Ok((!span.is_empty()).then_some(span))
}

fn encoded_at(prefix: &[Value], value: &Value) -> Result<Partition, ValueError> {
	let mut values = prefix.to_vec();
	values.push(value.clone());
	partition_of_exact_values(&values)
}

fn narrow_end(span: &mut PartitionSpan, end: Option<Partition>) {
	let Some(end) = end else {
		return;
	};
	span.end = Some(match span.end.take() {
		Some(held) => held.min(end),
		None => end,
	});
}

fn raise_start(span: &mut PartitionSpan, start: Partition) {
	if start > span.start {
		span.start = start;
	}
}

#[cfg(test)]
mod tests;
