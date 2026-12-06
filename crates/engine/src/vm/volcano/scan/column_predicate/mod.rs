// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::series::Series;
use reifydb_store_column::predicate::{ColRef, Predicate};
use reifydb_value::value::{Value, value_type::ValueType};

pub(crate) fn series_scan_predicate(
	series: &Series,
	key_range_start: Option<u64>,
	key_range_end: Option<u64>,
	variant_tag: Option<u8>,
) -> Option<Predicate> {
	let key = ColRef::from(series.key.column());
	let mut clauses = Vec::new();
	if let Some(value) = key_range_start.and_then(|raw| key_value(series, raw)) {
		clauses.push(Predicate::GtEq(key.clone(), value));
	}
	if let Some(value) = key_range_end.and_then(|raw| key_value(series, raw)) {
		clauses.push(Predicate::Lt(key, value));
	}
	if let Some(tag) = variant_tag {
		clauses.push(Predicate::Eq(ColRef::from("tag"), Value::Uint1(tag)));
	}
	match clauses.len() {
		0 => None,
		1 => clauses.pop(),
		_ => Some(Predicate::And(clauses)),
	}
}

fn key_value(series: &Series, raw: u64) -> Option<Value> {
	let expected = series.key_column_type().unwrap_or(ValueType::Uint64);
	let value = series.key_from_u64(raw);
	(value.get_type() == expected).then_some(value)
}

#[cfg(test)]
mod tests;
