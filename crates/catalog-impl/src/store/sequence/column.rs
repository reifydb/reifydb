// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::num::NonZeroU64;

use reifydb_model::{
	interface::catalog::{id::column::ColumnId, object::ObjectId},
	key::column::ColumnSequenceKey,
};
use reifydb_value::{
	error::ValueError,
	reifydb_assertions,
	value::{Value, value_type::ValueType},
};

use super::generator::SequenceTransaction;
use crate::{
	CatalogStore,
	store::sequence::generator::{
		i8::GeneratorI8, i16::GeneratorI16, i32::GeneratorI32, i64::GeneratorI64, i128::GeneratorI128,
		u8::GeneratorU8, u16::GeneratorU16, u32::GeneratorU32, u64::GeneratorU64, u128::GeneratorU128,
	},
};

pub struct ColumnSequence {}

impl ColumnSequence {
	pub(crate) fn next_values(
		txn: &mut impl SequenceTransaction,
		object: impl Into<ObjectId>,
		column: ColumnId,
		count: u64,
	) -> Result<Vec<Value>, ValueError> {
		let column = CatalogStore::get_column(&mut txn.as_transaction(), column)?;
		let key = ColumnSequenceKey::new(object, column.id);
		let ty = column.constraint.get_type();
		let Some(count) = NonZeroU64::new(count) else {
			return Ok(Vec::new());
		};

		Ok(match ty {
			ValueType::Int8 => GeneratorI8::next_run(txn, &key, count)?.map(Value::Int8).collect(),
			ValueType::Int16 => GeneratorI16::next_run(txn, &key, count)?.map(Value::Int16).collect(),
			ValueType::Int32 => GeneratorI32::next_run(txn, &key, count)?.map(Value::Int32).collect(),
			ValueType::Int64 => GeneratorI64::next_run(txn, &key, count)?.map(Value::Int64).collect(),
			ValueType::Int128 => GeneratorI128::next_run(txn, &key, count)?.map(Value::Int128).collect(),
			ValueType::Uint8 => GeneratorU8::next_run(txn, &key, count)?.map(Value::Uint8).collect(),
			ValueType::Uint16 => GeneratorU16::next_run(txn, &key, count)?.map(Value::Uint16).collect(),
			ValueType::Uint32 => GeneratorU32::next_run(txn, &key, count)?.map(Value::Uint32).collect(),
			ValueType::Uint64 => GeneratorU64::next_run(txn, &key, count)?.map(Value::Uint64).collect(),
			ValueType::Uint128 => GeneratorU128::next_run(txn, &key, count)?.map(Value::Uint128).collect(),
			_ => vec![Value::none_of(ty); count.get() as usize],
		})
	}

	pub(crate) fn set_value(
		txn: &mut impl SequenceTransaction,
		object: impl Into<ObjectId>,
		column: ColumnId,
		value: Value,
	) -> Result<(), ValueError> {
		let column = CatalogStore::get_column(&mut txn.as_transaction(), column)?;

		if !column.auto_increment {
			unimplemented!()
		}

		reifydb_assertions! {
			assert!(value.get_type() == column.constraint.get_type());
		}

		let key = ColumnSequenceKey::new(object, column.id);
		match value {
			Value::Int8(v) => GeneratorI8::set(txn, &key, v),
			Value::Int16(v) => GeneratorI16::set(txn, &key, v),
			Value::Int32(v) => GeneratorI32::set(txn, &key, v),
			Value::Int64(v) => GeneratorI64::set(txn, &key, v),
			Value::Int128(v) => GeneratorI128::set(txn, &key, v),
			Value::Uint8(v) => GeneratorU8::set(txn, &key, v),
			Value::Uint16(v) => GeneratorU16::set(txn, &key, v),
			Value::Uint32(v) => GeneratorU32::set(txn, &key, v),
			Value::Uint64(v) => GeneratorU64::set(txn, &key, v),
			Value::Uint128(v) => GeneratorU128::set(txn, &key, v),
			_ => unreachable!(),
		}
	}
}
