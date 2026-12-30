// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub(crate) mod span;

use std::{collections::BTreeMap, slice::from_ref};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_flow::compiler::child_plans;
use reifydb_model::{interface::catalog::object::ObjectId, internal_error, partition::partition_of_exact_values};
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_rql_expression::reference::VariableExpression;
use reifydb_rql_plan::{
	nodes::{PartitionKey, PartitionParameterScanNode, TableScanNode, ViewScanNode},
	query::QueryPlan,
};
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		dictionary::DictionaryId,
		partition::{Partition, ScanPartitions},
		value_type::{ValueType, scalar::ScalarType},
	},
};

use crate::transaction::operation::dictionary::DictionaryOperations;

pub(crate) fn scan_partitions(
	plan: &QueryPlan,
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
) -> Result<BTreeMap<ObjectId, ScanPartitions>, ValueError> {
	let recorded = RecordedPartitions::default();
	let mut collector = PartitionCollector {
		catalog,
		symbols,
		recorded,
	};
	collector.collect(plan, None, txn)?;
	Ok(collector.recorded.partitions)
}

#[derive(Default)]
struct RecordedPartitions {
	partitions: BTreeMap<ObjectId, ScanPartitions>,
}

impl RecordedPartitions {
	fn record(&mut self, source: ObjectId, partition: ScanPartitions) {
		self.partitions
			.entry(source)
			.and_modify(|held: &mut ScanPartitions| {
				if *held != partition {
					*held = ScanPartitions::All;
				}
			})
			.or_insert(partition);
	}
}

struct PartitionCollector<'a> {
	catalog: &'a Catalog,
	symbols: &'a SymbolTable,
	recorded: RecordedPartitions,
}

impl PartitionCollector<'_> {
	fn collect(
		&mut self,
		plan: &QueryPlan,
		parameter: Option<ScanPartitions>,
		rx: &mut Transaction<'_>,
	) -> Result<(), ValueError> {
		match plan {
			QueryPlan::TableScan(node) => self.record_table(node, parameter),
			QueryPlan::ViewScan(node) => self.record_view(node, parameter),
			QueryPlan::PartitionParameterScan(node) => self.collect_parameter(node, rx)?,
			other => self.collect_children(other, rx)?,
		}
		Ok(())
	}

	fn record_table(&mut self, node: &TableScanNode, parameter: Option<ScanPartitions>) {
		self.recorded.record(
			ObjectId::Table(node.source.def().id),
			parameter.or(node.partition.clone().map(ScanPartitions::One)).unwrap_or(ScanPartitions::All),
		);
	}

	fn record_view(&mut self, node: &ViewScanNode, parameter: Option<ScanPartitions>) {
		self.recorded.record(
			ObjectId::View(node.source.def().id()),
			match parameter {
				Some(ScanPartitions::Many(_)) | None => {
					node.partition.clone().map_or(ScanPartitions::All, ScanPartitions::One)
				}
				Some(chosen) => chosen,
			},
		);
	}

	fn collect_parameter(
		&mut self,
		node: &PartitionParameterScanNode,
		rx: &mut Transaction<'_>,
	) -> Result<(), ValueError> {
		let chosen = self.choose(&node.keys, rx)?;
		let parameter = narrowed(chosen);
		self.collect(&node.scan, parameter, rx)
	}

	fn choose(&self, keys: &[PartitionKey], rx: &mut Transaction<'_>) -> Result<ScanPartitions, ValueError> {
		match choose_partitions(keys, self.catalog, rx, self.symbols)? {
			Some(chosen) => Ok(chosen),
			None => choose_partition(keys, self.catalog, rx, self.symbols),
		}
	}

	fn collect_children(&mut self, plan: &QueryPlan, rx: &mut Transaction<'_>) -> Result<(), ValueError> {
		for child in child_plans(plan) {
			self.collect(child, None, rx)?;
		}
		Ok(())
	}
}

fn narrowed(chosen: ScanPartitions) -> Option<ScanPartitions> {
	match chosen {
		ScanPartitions::All => None,
		chosen => Some(chosen),
	}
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
	let reader = KeyReader {
		catalog,
		symbols,
	};
	let mut values = Vec::with_capacity(keys.len());
	let mut unknown = false;
	for key in keys {
		match reader.resolve(key, txn)? {
			Resolved::Value(value) => values.push(value),
			Resolved::Unknown => unknown = true,
			Resolved::Missing => return Ok(ScanPartitions::Nothing),
		}
	}
	if unknown {
		return Ok(ScanPartitions::All);
	}
	Ok(ScanPartitions::One(partition_of_exact_values(&values)?))
}

pub(crate) fn choose_partitions(
	keys: &[PartitionKey],
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	symbols: &SymbolTable,
) -> Result<Option<ScanPartitions>, ValueError> {
	let [key] = keys else {
		return Ok(None);
	};
	let (dictionary, key) = split_dictionary(key);
	let Some(values) = in_values(key, symbols) else {
		return Ok(None);
	};
	let Some(dictionary) = dictionary else {
		return choose_many(values);
	};
	let found = lookup(catalog, txn, dictionary, values)?;
	choose_found(found)
}

fn split_dictionary(key: &PartitionKey) -> (Option<DictionaryId>, &PartitionKey) {
	match key {
		PartitionKey::Dictionary {
			dictionary,
			key,
		} => (Some(*dictionary), key.as_ref()),
		other => (None, other),
	}
}

fn choose_found(found: Vec<Option<Value>>) -> Result<Option<ScanPartitions>, ValueError> {
	let nothing = Some(ScanPartitions::Nothing);
	let found = found.into_iter();
	let found = found.flatten();
	let found: Vec<Value> = found.collect();
	if found.is_empty() {
		return Ok(nothing);
	}
	choose_many(found)
}

fn choose_many(values: Vec<Value>) -> Result<Option<ScanPartitions>, ValueError> {
	let mut partitions: Vec<Partition> =
		values.iter().map(|value| partition_of_exact_values(from_ref(value))).collect::<Result<_, _>>()?;
	partitions.sort_unstable();
	partitions.dedup();
	Ok(Some(ScanPartitions::Many(partitions)))
}

fn in_values(key: &PartitionKey, symbols: &SymbolTable) -> Option<Vec<Value>> {
	match key {
		PartitionKey::In(items) => read_items(items, symbols),
		PartitionKey::InList {
			variable,
			ty,
		} => read_list(variable, ty, symbols),
		PartitionKey::Constant(_)
		| PartitionKey::Variable {
			..
		}
		| PartitionKey::Dictionary {
			..
		}
		| PartitionKey::Range {
			..
		}
		| PartitionKey::Prefix(_) => None,
	}
}

fn read_items(items: &[PartitionKey], symbols: &SymbolTable) -> Option<Vec<Value>> {
	let mut values = Vec::new();
	for item in items {
		add_item(&mut values, item, symbols)?;
	}
	Some(values)
}

fn add_item(values: &mut Vec<Value>, item: &PartitionKey, symbols: &SymbolTable) -> Option<()> {
	let value = resolve_partition_key(item, symbols)?;
	values.push(value);
	Some(())
}

fn read_list(variable: &VariableExpression, ty: &ValueType, symbols: &SymbolTable) -> Option<Vec<Value>> {
	let name = variable.name();
	let items = list_items(name, symbols)?;
	exact_items(items, ty)
}

fn exact_items(items: Vec<Value>, ty: &ValueType) -> Option<Vec<Value>> {
	let mut exact = Vec::new();
	for item in items {
		add_exact(&mut exact, item, ty)?;
	}
	Some(exact)
}

fn add_exact(exact: &mut Vec<Value>, item: Value, ty: &ValueType) -> Option<()> {
	if item.is_none() {
		return Some(());
	}
	let value = exact_value(item, ty)?;
	exact.push(value);
	Some(())
}

struct KeyReader<'a> {
	catalog: &'a Catalog,
	symbols: &'a SymbolTable,
}

impl KeyReader<'_> {
	fn resolve(&self, key: &PartitionKey, rx: &mut Transaction<'_>) -> Result<Resolved, ValueError> {
		match key {
			PartitionKey::Dictionary {
				dictionary,
				key,
			} => self.resolve_id(*dictionary, key, rx),
			key => self.resolve_value(key),
		}
	}

	fn resolve_value(&self, key: &PartitionKey) -> Result<Resolved, ValueError> {
		let value = resolve_partition_key(key, self.symbols);
		let resolved = resolve_known(value);
		Ok(resolved)
	}

	fn resolve_id(
		&self,
		dictionary: DictionaryId,
		key: &PartitionKey,
		rx: &mut Transaction<'_>,
	) -> Result<Resolved, ValueError> {
		let Some(value) = resolve_partition_key(key, self.symbols) else {
			return Ok(Resolved::Unknown);
		};
		let values = vec![value];
		let found = lookup(self.catalog, rx, dictionary, values)?;
		let resolved = resolve_first(found);
		Ok(resolved)
	}
}

fn resolve_known(value: Option<Value>) -> Resolved {
	value.map_or(Resolved::Unknown, Resolved::Value)
}

fn resolve_first(mut found: Vec<Option<Value>>) -> Resolved {
	match found.pop().flatten() {
		Some(id) => Resolved::Value(id),
		None => Resolved::Missing,
	}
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
	let decoded = ScalarType::try_from(&found.value_type).map_err(|error| {
		internal_error!("dictionary {:?} of a partition key cannot be decoded: {}", dictionary, error)
	})?;
	Ok(txn.find_in_dictionary(&found, &values)?.into_iter().map(|id| id.map(|id| id.to_value(decoded))).collect())
}

fn list_items(name: &str, symbols: &SymbolTable) -> Option<Vec<Value>> {
	let (value, _) = symbols.get(name)?.as_scalar()?;
	match value.clone() {
		Value::List(items, _) => Some(items),
		Value::Any(inner) => match *inner {
			Value::List(items, _) => Some(items),
			_ => None,
		},
		_ => None,
	}
}

fn resolve_partition_key(key: &PartitionKey, symbols: &SymbolTable) -> Option<Value> {
	match key {
		PartitionKey::Constant(value) => copy_constant(value),
		PartitionKey::Variable {
			variable,
			ty,
		} => resolve_variable(variable, ty, symbols),
		PartitionKey::In(_)
		| PartitionKey::InList {
			..
		}
		| PartitionKey::Dictionary {
			..
		}
		| PartitionKey::Range {
			..
		}
		| PartitionKey::Prefix(_) => None,
	}
}

fn copy_constant(value: &Value) -> Option<Value> {
	Some(value.clone())
}

fn resolve_variable(variable: &VariableExpression, ty: &ValueType, symbols: &SymbolTable) -> Option<Value> {
	let name = variable.name();
	let found = symbols.get(name)?;
	let (value, _) = found.as_scalar()?;
	let value = value.clone();
	exact_value(value, ty)
}

fn exact_value(value: Value, ty: &ValueType) -> Option<Value> {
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
