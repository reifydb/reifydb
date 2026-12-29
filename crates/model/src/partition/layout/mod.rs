// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{Value, dictionary::DictionaryId, partition::Partition, value_type::ValueType},
};

use crate::{
	interface::catalog::{
		column::Column,
		partition::{PartitionColumn, PartitionMode},
	},
	internal_error,
	partition::{BatchPartitions, partition_key_type, partition_of_values, partition_values},
};

pub trait DecodeIds {
	fn decode_ids(&mut self, dictionary: DictionaryId, ids: &[Value]) -> Result<Vec<Value>, ValueError>;
}

#[derive(Debug, Clone, PartialEq)]
enum KeyPart {
	Plain,
	StoredId,
	Decoded(DictionaryId),
}

#[derive(Debug, Clone, PartialEq)]
pub struct PartitionLayout {
	names: Vec<String>,
	indices: Vec<usize>,
	parts: Vec<KeyPart>,
	types: Vec<ValueType>,
}

impl PartitionLayout {
	pub fn of(columns: &[Column], partition_by: &[PartitionColumn]) -> Self {
		let mut layout = Self {
			names: Vec::with_capacity(partition_by.len()),
			indices: Vec::with_capacity(partition_by.len()),
			parts: Vec::with_capacity(partition_by.len()),
			types: Vec::with_capacity(partition_by.len()),
		};
		for declared in partition_by {
			let index = columns
				.iter()
				.position(|column| column.name == declared.name)
				.expect("partition column must exist (validated during planning)");
			let column = &columns[index];
			let part = match (declared.mode, column.dictionary_id) {
				(PartitionMode::Value, Some(dictionary)) => KeyPart::Decoded(dictionary),
				(PartitionMode::Value, None) => panic!(
					"partition column '{}' is keyed by value but has no dictionary (validated during planning)",
					declared.name
				),
				(PartitionMode::Stored, Some(_)) => KeyPart::StoredId,
				(PartitionMode::Stored, None) => KeyPart::Plain,
			};
			layout.types.push(match part {
				KeyPart::Decoded(_) => decoded_type(column),
				KeyPart::Plain | KeyPart::StoredId => partition_key_type(&column.constraint),
			});
			layout.names.push(declared.name.clone());
			layout.indices.push(index);
			layout.parts.push(part);
		}
		layout
	}

	pub fn is_empty(&self) -> bool {
		self.indices.is_empty()
	}

	pub fn indices(&self) -> &[usize] {
		&self.indices
	}

	pub fn keys_of<'r>(&self, rows: impl IntoIterator<Item = &'r [Value]>) -> Vec<Vec<Value>> {
		rows.into_iter().map(|row| self.indices.iter().map(|&index| row[index].clone()).collect()).collect()
	}

	pub fn values(&self, partition: &Partition) -> Result<Vec<Value>, ValueError> {
		partition_values(partition, &self.types)
	}

	pub fn partitions<D: DecodeIds + ?Sized>(
		&self,
		decoder: &mut D,
		keys: Vec<Vec<Value>>,
	) -> Result<BatchPartitions, ValueError> {
		let mut seen: HashSet<Partition> = HashSet::new();
		let mut partitions = BatchPartitions::default();
		for key in self.decoded(decoder, keys)? {
			let partition = partition_of_values(&key, &self.types)?;
			if seen.insert(partition.clone()) {
				partitions.distinct.push(partition.clone());
			}
			partitions.rows.push(partition);
		}
		Ok(partitions)
	}

	pub fn partition_of_constants(&self, values: &[Value]) -> Result<Partition, ValueError> {
		reifydb_assertions! {
			for ((name, part), value) in self.names.iter().zip(&self.parts).zip(values) {
				assert!(
					*part != KeyPart::StoredId || matches!(value, Value::DictionaryId(_, _)),
					"partition column '{}' keys the entry id but was read with the constant {:?}: it must be \
					 looked up in the dictionary first, otherwise the read misses the partition",
					name,
					value
				);
			}
		}
		partition_of_values(values, &self.types)
	}

	fn decoded<D: DecodeIds + ?Sized>(
		&self,
		decoder: &mut D,
		mut keys: Vec<Vec<Value>>,
	) -> Result<Vec<Vec<Value>>, ValueError> {
		self.assert_stored_cells(&keys);
		for (at, part) in self.parts.iter().enumerate() {
			let KeyPart::Decoded(dictionary) = part else {
				continue;
			};
			let ids: Vec<Value> = keys.iter().map(|key| key[at].clone()).collect();
			let values = decoder.decode_ids(*dictionary, &ids)?;
			if values.len() != ids.len() {
				return Err(internal_error!(
					"partition column {} decoded {} values for {} ids",
					self.names[at],
					values.len(),
					ids.len()
				));
			}
			for (key, value) in keys.iter_mut().zip(values) {
				key[at] = value;
			}
		}
		Ok(keys)
	}

	#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
	fn assert_stored_cells(&self, keys: &[Vec<Value>]) {
		reifydb_assertions! {
			for key in keys {
				assert_eq!(
					self.parts.len(),
					key.len(),
					"one value per partition column, otherwise the dictionary check skips columns"
				);
				for ((name, part), value) in self.names.iter().zip(&self.parts).zip(key) {
					assert!(
						*part == KeyPart::Plain || matches!(value, Value::DictionaryId(_, _) | Value::None { .. }),
						"partition column '{}' is dictionary-encoded but was keyed from {:?}: stored rows key the \
						 entry id, so a plain value lands in a different partition",
						name,
						value
					);
				}
			}
		}
	}
}

fn decoded_type(column: &Column) -> ValueType {
	match column.constraint.get_type() {
		ValueType::DictionaryId(decoded) => decoded.spec().value_type.clone(),
		declared => declared,
	}
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests;
