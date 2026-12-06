// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, slice::from_ref};

use reifydb_catalog::catalog::Catalog;
use reifydb_core::{
	interface::catalog::object::ObjectId,
	internal_error,
	value::batch::scalar::{is_scalar, scalar_value},
};
use reifydb_evaluate::stack::{SymbolTable, Variable};
use reifydb_flow::compiler::child_plans;
use reifydb_rql::{nodes::PartitionKey, query::QueryPlan};
use reifydb_transaction::transaction::{ScanLayout, Transaction};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		dictionary::DictionaryId,
		partition::{Partition, ScanPartitions},
		value_type::ValueType,
	},
};

use crate::transaction::operation::dictionary::DictionaryOperations;

pub(crate) fn scan_partitions(
	plan: &QueryPlan,
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
) -> Result<BTreeMap<ObjectId, ScanPartitions>, ValueError> {
	let mut partitions = BTreeMap::new();
	collect_partitions(plan, None, catalog, txn, symbols, &mut partitions)?;
	Ok(partitions)
}

fn collect_partitions(
	plan: &QueryPlan,
	parameter: Option<ScanPartitions>,
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
	partitions: &mut BTreeMap<ObjectId, ScanPartitions>,
) -> Result<(), ValueError> {
	let mut record = |source: ObjectId, partition: ScanPartitions| {
		partitions
			.entry(source)
			.and_modify(|held: &mut ScanPartitions| {
				if *held != partition {
					*held = ScanPartitions::All;
				}
			})
			.or_insert(partition);
	};
	match plan {
		QueryPlan::TableScan(node) => record(
			ObjectId::Table(node.source.def().id),
			parameter.or(node.partition.map(ScanPartitions::One)).unwrap_or(ScanPartitions::All),
		),
		QueryPlan::ViewScan(node) => record(
			ObjectId::View(node.source.def().id()),
			match parameter {
				Some(ScanPartitions::Many(_)) | None => {
					node.partition.map_or(ScanPartitions::All, ScanPartitions::One)
				}
				Some(chosen) => chosen,
			},
		),
		QueryPlan::PartitionParameterScan(node) => {
			let chosen = match choose_partitions(&node.keys, catalog, txn, symbols)? {
				Some(chosen) => chosen,
				None => choose_partition(&node.keys, catalog, txn, symbols)?,
			};
			let parameter = match chosen {
				ScanPartitions::All => None,
				chosen => Some(chosen),
			};
			collect_partitions(&node.scan, parameter, catalog, txn, symbols, partitions)?;
		}
		other => {
			for child in child_plans(other) {
				collect_partitions(child, None, catalog, txn, symbols, partitions)?;
			}
		}
	}
	Ok(())
}

enum Resolved {
	Value(Value),
	Unknown,
	Missing,
}

pub(crate) fn choose_partition(
	keys: &[PartitionKey],
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
) -> Result<ScanPartitions, ValueError> {
	if txn.layout() == ScanLayout::Column {
		return Ok(ScanPartitions::All);
	}
	let mut values = Vec::with_capacity(keys.len());
	let mut unknown = false;
	for key in keys {
		match resolve_key(key, catalog, txn, symbols)? {
			Resolved::Value(value) => values.push(value),
			Resolved::Unknown => unknown = true,
			Resolved::Missing => return Ok(ScanPartitions::Nothing),
		}
	}
	if unknown {
		return Ok(ScanPartitions::All);
	}
	Ok(ScanPartitions::One(Partition::of(&values)))
}

pub(crate) fn choose_partitions(
	keys: &[PartitionKey],
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
) -> Result<Option<ScanPartitions>, ValueError> {
	let (ScanLayout::Row, [key]) = (txn.layout(), keys) else {
		return Ok(None);
	};
	let (dictionary, key) = match key {
		PartitionKey::Dictionary {
			dictionary,
			key,
		} => (Some(*dictionary), key.as_ref()),
		other => (None, other),
	};
	let Some(values) = in_values(key, symbols) else {
		return Ok(None);
	};
	let values = match dictionary {
		Some(dictionary) => {
			let found: Vec<Value> =
				lookup(catalog, txn, dictionary, values)?.into_iter().flatten().collect();
			if found.is_empty() {
				return Ok(Some(ScanPartitions::Nothing));
			}
			found
		}
		None => values,
	};
	let mut partitions: Vec<Partition> = values.iter().map(|value| Partition::of(from_ref(value))).collect();
	partitions.sort_unstable_by(|a, b| b.cmp(a));
	partitions.dedup();
	Ok(Some(ScanPartitions::Many(partitions)))
}

fn in_values(key: &PartitionKey, symbols: &SymbolTable) -> Option<Vec<Value>> {
	match key {
		PartitionKey::In(items) => {
			items.iter().map(|item| resolve_partition_key(item, symbols)).collect::<Option<Vec<_>>>()
		}
		PartitionKey::InList {
			variable,
			ty,
		} => list_items(variable.name(), symbols)?
			.into_iter()
			.filter(|value| !matches!(value, Value::None { .. }))
			.map(|value| exact_partition_value(value, ty))
			.collect::<Option<Vec<_>>>(),
		PartitionKey::Constant(_)
		| PartitionKey::Variable {
			..
		}
		| PartitionKey::Dictionary {
			..
		} => None,
	}
}

fn resolve_key(
	key: &PartitionKey,
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
) -> Result<Resolved, ValueError> {
	let PartitionKey::Dictionary {
		dictionary,
		key,
	} = key
	else {
		return Ok(resolve_partition_key(key, symbols).map_or(Resolved::Unknown, Resolved::Value));
	};
	let Some(value) = resolve_partition_key(key, symbols) else {
		return Ok(Resolved::Unknown);
	};
	Ok(match lookup(catalog, txn, *dictionary, vec![value])?.pop().flatten() {
		Some(id) => Resolved::Value(id),
		None => Resolved::Missing,
	})
}

fn lookup(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	dictionary: DictionaryId,
	values: Vec<Value>,
) -> Result<Vec<Option<Value>>, ValueError> {
	let found = catalog.find_dictionary(txn, dictionary)?.ok_or_else(|| {
		internal_error!("dictionary {:?} of a partition key is not in the catalog", dictionary)
	})?;
	Ok(txn.find_in_dictionary(&found, &values)?.into_iter().map(|id| id.map(Value::DictionaryId)).collect())
}

fn list_items(name: &str, symbols: &SymbolTable) -> Option<Vec<Value>> {
	let Some(Variable::Columns {
		batch,
	}) = symbols.get(name)
	else {
		return None;
	};
	if !is_scalar(batch) {
		return None;
	}
	match scalar_value(batch).ok()? {
		Value::List(items) => Some(items),
		Value::Any(inner) => match *inner {
			Value::List(items) => Some(items),
			_ => None,
		},
		_ => None,
	}
}

fn resolve_partition_key(key: &PartitionKey, symbols: &SymbolTable) -> Option<Value> {
	let (variable, ty) = match key {
		PartitionKey::Constant(value) => return Some(value.clone()),
		PartitionKey::Variable {
			variable,
			ty,
		} => (variable, ty),
		PartitionKey::In(_)
		| PartitionKey::InList {
			..
		}
		| PartitionKey::Dictionary {
			..
		} => return None,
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
	exact_partition_value(scalar_value(batch).ok()?, ty)
}

fn exact_partition_value(value: Value, ty: &ValueType) -> Option<Value> {
	if let Some(integer) = integer_of(&value) {
		return integer_as(integer, ty);
	}
	if value.get_type() != *ty {
		return None;
	}
	match value {
		Value::Bool(_)
		| Value::Utf8(_)
		| Value::Date(_)
		| Value::DateTime(_)
		| Value::Time(_)
		| Value::Duration(_)
		| Value::Uuid4(_)
		| Value::Uuid7(_)
		| Value::IdentityId(_) => Some(value),
		_ => None,
	}
}

fn integer_of(value: &Value) -> Option<i128> {
	match value {
		Value::Int8(v) => Some(i128::from(*v)),
		Value::Int16(v) => Some(i128::from(*v)),
		Value::Int32(v) => Some(i128::from(*v)),
		Value::Int64(v) => Some(i128::from(*v)),
		Value::Int128(v) => Some(*v),
		Value::Uint8(v) => Some(i128::from(*v)),
		Value::Uint16(v) => Some(i128::from(*v)),
		Value::Uint32(v) => Some(i128::from(*v)),
		Value::Uint64(v) => Some(i128::from(*v)),
		Value::Uint128(v) => i128::try_from(*v).ok(),
		_ => None,
	}
}

fn integer_as(integer: i128, ty: &ValueType) -> Option<Value> {
	match ty {
		ValueType::Int8 => i8::try_from(integer).ok().map(Value::Int8),
		ValueType::Int16 => i16::try_from(integer).ok().map(Value::Int16),
		ValueType::Int32 => i32::try_from(integer).ok().map(Value::Int32),
		ValueType::Int64 => i64::try_from(integer).ok().map(Value::Int64),
		ValueType::Int128 => Some(Value::Int128(integer)),
		ValueType::Uint8 => u8::try_from(integer).ok().map(Value::Uint8),
		ValueType::Uint16 => u16::try_from(integer).ok().map(Value::Uint16),
		ValueType::Uint32 => u32::try_from(integer).ok().map(Value::Uint32),
		ValueType::Uint64 => u64::try_from(integer).ok().map(Value::Uint64),
		ValueType::Uint128 => u128::try_from(integer).ok().map(Value::Uint128),
		_ => None,
	}
}

#[cfg(test)]
mod tests;
