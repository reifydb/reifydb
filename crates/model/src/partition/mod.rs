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
	util::{cowvec::CowVec, hash::xxh3_64},
	value::{
		Value,
		constraint::{Constraint, TypeConstraint},
		partition::{Partition, extend_hash_key},
		value_type::ValueType,
	},
};

use crate::{
	interface::catalog::{column::Column, object::ObjectId, partition::PartitionColumn, queue::Queue},
	internal_error,
};

pub mod layout;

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

pub fn partition_key_type(constraint: &TypeConstraint) -> ValueType {
	match constraint.constraint() {
		Some(Constraint::Dictionary(_, id_type)) => id_type.clone(),
		_ => constraint.get_type(),
	}
}

pub fn partition_col_indices(columns: &[Column], partition_by: &[PartitionColumn]) -> Vec<usize> {
	partition_by
		.iter()
		.map(|declared| {
			columns.iter()
				.position(|column| column.name == declared.name)
				.expect("partition column must exist (validated during planning)")
		})
		.collect()
}

pub fn stored_partitions_of_rows(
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

fn shape_partition_types(shape: &RowShape, indices: &[usize]) -> Vec<ValueType> {
	indices.iter().map(|&index| partition_key_type(&shape.fields()[index].constraint)).collect()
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

	#[error("cannot key partition column `{column}` by {form}: it is not a dictionary column")]
	KeyFormOnPlainColumn {
		column: String,
		form: String,
		fragment: Fragment,
	},

	#[error("cannot key partition column `{column}` by value: a queue keys its partitions by the stored value")]
	ValueModeOnQueue {
		column: String,
		fragment: Fragment,
	},

	#[error(
		"cannot partition by dictionary column `{column}` without a key form: write dictionary::id({column}) or dictionary::value({column})"
	)]
	BareDictionaryColumn {
		column: String,
		fragment: Fragment,
	},

	#[error(
		"cannot filter partition column `{column}` by a range: it is keyed by dictionary::id({column}), whose order is not the order of the values"
	)]
	RangeOnDictionaryId {
		column: String,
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

			PartitionError::KeyFormOnPlainColumn {
				column,
				form,
				fragment,
			} => Diagnostic {
				code: "PART_008".to_string(),
				rql: None,
				message: format!(
					"cannot key partition column `{}` by {}: it is not a dictionary column",
					column, form
				),
				column: None,
				fragment,
				label: Some(format!("dictionary::{}(..) on a plain column", form)),
				help: Some(format!(
					"dictionary::id(..) and dictionary::value(..) choose the key of a dictionary column; a plain column is keyed by its own value, so write `{}` alone",
					column
				)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			PartitionError::ValueModeOnQueue {
				column,
				fragment,
			} => Diagnostic {
				code: "PART_009".to_string(),
				rql: None,
				message: format!(
					"cannot key partition column `{}` by value: a queue keys its partitions by the stored value",
					column
				),
				column: None,
				fragment,
				label: Some("dictionary::value(..) on a queue".to_string()),
				help: Some(format!(
					"a queue places an item from its stored row alone, so a dictionary partition column is keyed by its entry id; write dictionary::id({})",
					column
				)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			PartitionError::BareDictionaryColumn {
				column,
				fragment,
			} => Diagnostic {
				code: "PART_010".to_string(),
				rql: None,
				message: format!(
					"cannot partition by dictionary column `{}` without a key form: write dictionary::id({}) or dictionary::value({})",
					column, column, column
				),
				column: None,
				fragment,
				label: Some("dictionary partition column without a key form".to_string()),
				help: Some(format!(
					"dictionary::id({}) keys rows by the dictionary entry id, dictionary::value({}) by the decoded value",
					column, column
				)),
				notes: vec![],
				cause: None,
				operator_chain: None,
			},

			PartitionError::RangeOnDictionaryId {
				column,
				fragment,
			} => Diagnostic {
				code: "PART_011".to_string(),
				rql: None,
				message: format!(
					"cannot filter partition column `{}` by a range: it is keyed by dictionary::id({}), whose order is not the order of the values",
					column, column
				),
				column: None,
				fragment,
				label: Some("range on a partition column keyed by dictionary id".to_string()),
				help: Some(format!(
					"dictionary entry ids follow insertion order, so a range over them would return the wrong rows; declare the partition column as dictionary::value({}) to filter it by a range",
					column
				)),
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
