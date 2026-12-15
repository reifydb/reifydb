// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;

use reifydb_codec::{
	key::{
		serializer::KeySerializer,
		sort::SortOrder,
		value::{extend_value_with_direction, read_value_with_direction},
	},
	row::{bytes::EncodedBytes, queue::EncodedQueueRow, shape::RowShape},
};
use reifydb_value::{
	error::{Diagnostic, IntoDiagnostic, ValueError},
	fragment::Fragment,
	reifydb_assertions,
	util::{cowvec::CowVec, hash::xxh3_64},
	value::{
		Value,
		constraint::{Constraint, TypeConstraint},
		partition::{Partition, extend_hash_key},
		value_type::ValueType,
	},
};

use crate::{
	interface::catalog::{column::Column, object::ObjectId, queue::Queue},
	internal_error,
};

pub const PARTITION_KEY_LIMIT: usize = u16::MAX as usize;

#[derive(Debug, Default)]
pub struct BatchPartitions {
	pub rows: Vec<Partition>,
	pub distinct: Vec<Partition>,
}

pub fn partition_exists_row() -> EncodedBytes {
	EncodedBytes(CowVec::new(Vec::new()))
}

pub fn partition_of_values(values: &[Value], types: &[ValueType]) -> Result<Partition, ValueError> {
	assert_eq!(values.len(), types.len(), "one type per partition value, otherwise a value is left out of the key");
	let mut serializer = KeySerializer::new();
	for (value, ty) in values.iter().zip(types) {
		let fitted = match value {
			Value::Decimal(_)
			| Value::None {
				..
			}
			| Value::List(..)
			| Value::Record(..)
			| Value::Tuple(..) => Cow::Owned(value.clone().adopt(ty)?),
			value => Cow::Borrowed(value),
		};
		extend_value_with_direction(&mut serializer, &fitted, ty, SortOrder::Desc)?;
	}
	let encoded = serializer.finish();
	if encoded.len() > PARTITION_KEY_LIMIT {
		return Err(PartitionError::PartitionKeyTooLarge {
			bytes: encoded.len(),
		}
		.into());
	}
	Ok(Partition::from_encoded(&encoded))
}

pub fn partition_of_exact_values(values: &[Value]) -> Result<Partition, ValueError> {
	assert!(
		values.iter().all(|value| !matches!(value, Value::None { .. } | Value::Decimal(_))),
		"a value keyed by its own type must not need the column type, otherwise it lands in a different partition"
	);
	let types: Vec<ValueType> = values.iter().map(Value::get_type).collect();
	partition_of_values(values, &types)
}

pub fn partition_values(partition: &Partition, types: &[ValueType]) -> Result<Vec<Value>, ValueError> {
	let mut input = partition.as_bytes();
	let values = types
		.iter()
		.map(|ty| read_value_with_direction(&mut input, ty, SortOrder::Desc))
		.collect::<Result<Vec<_>, ValueError>>()?;
	if !input.is_empty() {
		return Err(internal_error!("a partition key holds {} bytes past its last value", input.len()));
	}
	Ok(values)
}

pub fn partition_types(columns: &[Column], partition_by: &[String]) -> Vec<ValueType> {
	partition_by
		.iter()
		.map(|name| {
			columns.iter()
				.find(|c| c.name == *name)
				.expect("partition column must exist (validated during planning)")
		})
		.map(|column| partition_key_type(&column.constraint))
		.collect()
}

pub fn partition_key_type(constraint: &TypeConstraint) -> ValueType {
	match constraint.constraint() {
		Some(Constraint::Dictionary(_, id_type)) => *id_type,
		_ => constraint.get_type(),
	}
}

pub fn shape_partition_types(shape: &RowShape, indices: &[usize]) -> Vec<ValueType> {
	indices.iter().map(|&index| partition_key_type(&shape.fields()[index].constraint)).collect()
}

pub fn partitions_of_rows(
	shape: &RowShape,
	indices: &[usize],
	rows: &[EncodedBytes],
) -> Result<Vec<Partition>, ValueError> {
	let types = shape_partition_types(shape, indices);
	rows.iter()
		.map(|row| {
			let values: Vec<Value> = indices.iter().map(|&index| shape.get_value(row, index)).collect();
			partition_of_values(&values, &types)
		})
		.collect()
}

#[cfg_attr(not(reifydb_assertions), allow(unused_variables))]
pub fn partition_of(columns: &[Column], partition_by: &[String], values: &[Value]) -> Result<Partition, ValueError> {
	reifydb_assertions! {
		assert_eq!(
			partition_by.len(),
			values.len(),
			"one value per partition column, otherwise the dictionary check skips columns"
		);
		for (name, value) in partition_by.iter().zip(values) {
			let column = columns
				.iter()
				.find(|c| c.name == *name)
				.expect("partition column must exist (validated during planning)");
			assert!(
				column.dictionary_id.is_none() || matches!(value, Value::DictionaryId(_, _) | Value::None { .. }),
				"partition column '{}' is dictionary-encoded but was keyed from {:?}: stored rows key the \
				 entry id, so a plain value lands in a different partition",
				name,
				value
			);
		}
	}
	partition_of_values(values, &partition_types(columns, partition_by))
}

pub fn partition_col_indices(columns: &[Column], partition_by: &[String]) -> Vec<usize> {
	partition_by
		.iter()
		.map(|pb| {
			columns.iter()
				.position(|c| c.name == *pb)
				.expect("partition column must exist (validated during planning)")
		})
		.collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct QueuePlacement {
	pub partition: Partition,
	pub key_hash: Option<u64>,
}

impl QueuePlacement {
	pub fn new(partition: Option<Partition>, key_hash: Option<u64>) -> Self {
		Self {
			partition: partition.unwrap_or(Queue::UNPARTITIONED),
			key_hash,
		}
	}
}

pub fn ordered_key_hash(value: &Value) -> u64 {
	let plain = match value {
		Value::None {
			..
		} => Value::none(),
		value => value.clone(),
	};
	xxh3_64(&extend_hash_key(&plain, Vec::new())).0
}

pub fn ordered_by_index(queue: &Queue) -> Result<Option<usize>, ValueError> {
	let Some(ordered_by) = queue.ordered_by() else {
		return Ok(None);
	};
	let index = queue.columns.iter().position(|c| c.name == *ordered_by).ok_or_else(|| {
		internal_error!("queue {} declares ordered_by {} which is not a column", queue.name, ordered_by)
	})?;
	Ok(Some(index))
}

pub fn partition_by_indices(queue: &Queue) -> Vec<usize> {
	partition_col_indices(&queue.columns, &queue.partition_by)
}

pub fn placement_of(
	shape: &RowShape,
	row: &EncodedQueueRow,
	partition_by: &[usize],
	ordered_by: Option<usize>,
) -> Result<QueuePlacement, ValueError> {
	let partition = match partition_by.is_empty() {
		true => None,
		false => {
			let values: Vec<Value> =
				partition_by.iter().map(|&index| shape.get_value(row.as_slice(), index)).collect();
			Some(partition_of_values(&values, &shape_partition_types(shape, partition_by))?)
		}
	};
	Ok(QueuePlacement::new(
		partition,
		ordered_by.map(|index| ordered_key_hash(&shape.get_value(row.as_slice(), index))),
	))
}

#[derive(Debug, thiserror::Error)]
pub enum PartitionError {
	#[error("cannot change partition column via UPDATE on object {object}: partition columns are immutable")]
	ImmutablePartitionColumn {
		object: ObjectId,
	},

	#[error("partition key of {bytes} bytes is over the limit of 65535 bytes")]
	PartitionKeyTooLarge {
		bytes: usize,
	},

	#[error(
		"partition column changed by a pre-insert hook on object {object}: the row no longer belongs to its partition"
	)]
	PartitionColumnChangedByHook {
		object: ObjectId,
	},

	#[error("cannot partition by column `{column}`: a {ty} value cannot be a partition key")]
	UnsupportedPartitionColumn {
		column: String,
		ty: ValueType,
		fragment: Fragment,
	},
}

impl IntoDiagnostic for PartitionError {
	fn into_diagnostic(self) -> Diagnostic {
		match self {
			PartitionError::ImmutablePartitionColumn {
				object,
			} => Diagnostic {
				code: "PART_002".to_string(),
				rql: None,
				message: format!(
					"cannot change partition column via UPDATE on object {}: partition columns are immutable",
					object
				),
				column: None,
				fragment: Fragment::None,
				label: Some("partition column change rejected".to_string()),
				help: Some(
					"partition columns determine a row's physical location and cannot be updated; delete and re-insert the row instead"
						.to_string(),
				),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			PartitionError::PartitionKeyTooLarge {
				bytes,
			} => Diagnostic {
				code: "PART_007".to_string(),
				rql: None,
				message: format!("partition key of {} bytes is over the limit of 65535 bytes", bytes),
				column: None,
				fragment: Fragment::None,
				label: Some("partition key too large".to_string()),
				help: Some(
					"the values of the partition columns are stored in every row key; partition by shorter values or fewer columns"
						.to_string(),
				),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			PartitionError::PartitionColumnChangedByHook {
				object,
			} => Diagnostic {
				code: "PART_006".to_string(),
				rql: None,
				message: format!(
					"partition column changed by a pre-insert hook on object {}: the row no longer belongs to its partition",
					object
				),
				column: None,
				fragment: Fragment::None,
				label: Some("partition column change rejected".to_string()),
				help: Some(
					"a pre-insert hook must not change a partition column, since the row's partition is fixed before hooks run"
						.to_string(),
				),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			PartitionError::UnsupportedPartitionColumn {
				column,
				ty,
				fragment,
			} => Diagnostic {
				code: "PART_005".to_string(),
				rql: None,
				message: format!("cannot partition by column `{}`: a {} value cannot be a partition key", column, ty),
				column: None,
				fragment,
				label: Some("unsupported partition column".to_string()),
				help: Some(
					"a value of this type has no key encoding, so it cannot address a partition; partition by a column of another type"
						.to_string(),
				),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},
		}
	}
}

impl From<PartitionError> for ValueError {
	fn from(err: PartitionError) -> Self {
		ValueError(Box::new(err.into_diagnostic()))
	}
}

#[cfg(test)]
#[allow(clippy::disallowed_methods)]
mod tests;
