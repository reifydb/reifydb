// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{HashMap, HashSet};

use reifydb_flow::operator::source::{ResolvedIds, dictionary_column};
use reifydb_model::{
	interface::catalog::{
		column::Column,
		partition::{PartitionColumn, PartitionMode},
	},
	internal_err,
	partition::layout::{DecodeIds, PartitionLayout},
	value::cast::cast_value,
};
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		dictionary::{DictionaryEntryId, DictionaryId},
		partition::Partition,
		value_type::{ValueType, field::FieldType, scalar::ScalarType},
	},
};

use crate::operator::host::{HostContext, HostFind};

#[derive(Clone)]
pub enum RowKey {
	Missing,
	Unmatched,
	Found(Partition),
	Values(Vec<Value>),
}

#[derive(Default)]
pub struct DictionaryMemo {
	found: HashMap<(DictionaryId, Value), Option<DictionaryEntryId>>,
}

impl DictionaryMemo {
	fn find(
		&mut self,
		host: &mut dyn HostContext,
		dictionary: DictionaryId,
		values: &[Value],
		intern: bool,
	) -> Result<Vec<Option<DictionaryEntryId>>, ValueError> {
		let mut seen = HashSet::new();
		let missing: Vec<Value> = values
			.iter()
			.filter(|value| {
				!self.found.contains_key(&(dictionary, (*value).clone()))
					&& seen.insert((*value).clone())
			})
			.cloned()
			.collect();
		if !missing.is_empty() {
			let ids = match intern {
				true => {
					let Some(entries) = host.dictionary(dictionary)? else {
						return internal_err!(
							"lookup dictionary {:?} is not in the catalog",
							dictionary
						);
					};
					host.dictionary_intern(&entries, &missing)?.into_iter().map(Some).collect()
				}
				false => host.dictionary_find(dictionary, &missing)?,
			};
			if ids.len() != missing.len() {
				return internal_err!(
					"dictionary find answered {} ids for {} values",
					ids.len(),
					missing.len()
				);
			}
			self.found.extend(missing.into_iter().map(|value| (dictionary, value)).zip(ids));
		}
		Ok(values.iter().map(|value| self.found[&(dictionary, value.clone())]).collect())
	}
}

enum SlotKey {
	Plain,
	Id(DictionaryId),
	Decoded(DictionaryId),
}

struct PartitionSlot {
	target: ValueType,
	key: SlotKey,
	decoded: Option<ScalarType>,
}

pub struct PartitionLookup<'a> {
	partition_by: &'a [PartitionColumn],
	slots: Vec<Option<PartitionSlot>>,
	layout: Option<PartitionLayout>,
	intern: bool,
}

impl<'a> PartitionLookup<'a> {
	pub fn new(columns: &'a [Column], partition_by: &'a [PartitionColumn], intern: bool) -> Self {
		let slots: Vec<Option<PartitionSlot>> = partition_by
			.iter()
			.map(|declared| {
				columns.iter().find(|column| column.name == declared.name).map(|column| PartitionSlot {
					target: column.constraint.get_type(),
					key: match (column.dictionary_id, declared.mode) {
						(None, _) => SlotKey::Plain,
						(Some(dictionary), PartitionMode::Stored) => SlotKey::Id(dictionary),
						(Some(dictionary), PartitionMode::Value) => {
							SlotKey::Decoded(dictionary)
						}
					},
					decoded: column.decoded_type().ok(),
				})
			})
			.collect();
		let layout = slots.iter().all(Option::is_some).then(|| PartitionLayout::of(columns, partition_by));
		Self {
			partition_by,
			slots,
			layout,
			intern,
		}
	}

	fn keyed(&self, key: &[Value]) -> Result<Partition, ValueError> {
		match &self.layout {
			Some(layout) => layout.partition_of_constants(key),
			None => internal_err!("lookup keys a partition column that is not a column of the right side"),
		}
	}

	pub fn partition(
		&self,
		host: &mut dyn HostContext,
		memo: &mut DictionaryMemo,
		values: &[Value],
	) -> Result<Option<Partition>, ValueError> {
		if self.partition_by.len() != values.len() {
			return internal_err!(
				"lookup keys {} values against {} partition columns",
				values.len(),
				self.partition_by.len()
			);
		}
		let mut keyed = Vec::with_capacity(values.len());
		for ((declared, slot), value) in self.partition_by.iter().zip(&self.slots).zip(values) {
			if matches!(value, Value::None { .. }) {
				return Ok(None);
			}
			let Some(slot) = slot else {
				return internal_err!(
					"lookup partition column {} is not a column of the right side",
					declared.name
				);
			};
			let value = cast_value(value.clone(), &slot.target)?;
			match slot.key {
				SlotKey::Id(dictionary) => {
					let Some(decoded) = slot.decoded else {
						return internal_err!(
							"lookup partition column {} of type {} cannot be a dictionary id",
							declared.name,
							slot.target
						);
					};
					match memo.find(host, dictionary, &[value], self.intern)?[0] {
						Some(id) => keyed.push(id.to_value(decoded)),
						None => return Ok(None),
					}
				}
				SlotKey::Plain | SlotKey::Decoded(_) => keyed.push(value),
			}
		}
		Ok(Some(self.keyed(&keyed)?))
	}

	pub fn keys(
		&self,
		host: &mut dyn HostContext,
		memo: &mut DictionaryMemo,
		columns: &[(Option<FieldType>, Vec<Value>)],
		rows: usize,
	) -> Result<Vec<RowKey>, ValueError> {
		let full: Vec<usize> = (0..rows)
			.filter(|&row| columns.iter().all(|(_, values)| !matches!(values[row], Value::None { .. })))
			.collect();
		let mut keys = vec![RowKey::Missing; rows];
		if full.is_empty() {
			return Ok(keys);
		}
		match self.found(host, memo, columns, &full)? {
			Some(found) => {
				for (&row, key) in full.iter().zip(found) {
					keys[row] = key;
				}
			}
			None => {
				for &row in &full {
					keys[row] = RowKey::Values(
						columns.iter().map(|(_, values)| values[row].clone()).collect(),
					);
				}
			}
		}
		Ok(keys)
	}

	fn found(
		&self,
		host: &mut dyn HostContext,
		memo: &mut DictionaryMemo,
		columns: &[(Option<FieldType>, Vec<Value>)],
		full: &[usize],
	) -> Result<Option<Vec<RowKey>>, ValueError> {
		if self.partition_by.len() != columns.len() {
			return Ok(None);
		}
		let mut keyed: Vec<Vec<Value>> = full.iter().map(|_| Vec::with_capacity(columns.len())).collect();
		let mut matched = vec![true; full.len()];
		for (slot, (field_type, values)) in self.slots.iter().zip(columns) {
			let Some(slot) = slot else {
				return Ok(None);
			};
			let supplied = field_type.as_ref().and_then(dictionary_column);
			match slot.key {
				SlotKey::Id(dictionary) if supplied == Some(dictionary) => {
					for (key, &row) in keyed.iter_mut().zip(full) {
						key.push(values[row].clone());
					}
					continue;
				}
				SlotKey::Decoded(dictionary) if supplied == Some(dictionary) => {
					let ids: Vec<Value> = full.iter().map(|&row| values[row].clone()).collect();
					let decoded = ResolvedIds(&mut HostFind(host)).decode_ids(dictionary, &ids)?;
					for (key, value) in keyed.iter_mut().zip(decoded) {
						key.push(value);
					}
					continue;
				}
				_ => {}
			}
			let mut cast = Vec::with_capacity(full.len());
			for &row in full {
				match cast_value(values[row].clone(), &slot.target) {
					Ok(value) => cast.push(value),
					Err(_) => return Ok(None),
				}
			}
			match slot.key {
				SlotKey::Id(dictionary) => {
					let Some(decoded) = slot.decoded else {
						return internal_err!(
							"lookup partition column of type {} cannot be a dictionary id",
							slot.target
						);
					};
					let ids = memo.find(host, dictionary, &cast, self.intern)?;
					for ((key, hit), id) in keyed.iter_mut().zip(matched.iter_mut()).zip(ids) {
						match id {
							Some(id) => key.push(id.to_value(decoded)),
							None => *hit = false,
						}
					}
				}
				SlotKey::Plain | SlotKey::Decoded(_) => {
					for (key, value) in keyed.iter_mut().zip(cast) {
						key.push(value);
					}
				}
			}
		}
		Ok(Some(keyed
			.into_iter()
			.zip(matched)
			.map(|(key, hit)| match hit {
				true => self.keyed(&key).map(RowKey::Found),
				false => Ok(RowKey::Unmatched),
			})
			.collect::<Result<_, ValueError>>()?))
	}
}
