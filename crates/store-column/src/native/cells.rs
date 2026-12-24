// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use postcard::{from_bytes, to_allocvec};
use reifydb_model::internal_error;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		constraint::{precision::Precision, scale::Scale},
		decimal::Decimal,
		to_value::ToValue,
		value_type::field::FieldType,
	},
};
use uuid::Uuid;
use vortex_array::{
	ArrayRef, ExecutionCtx,
	arrays::{
		ExtensionArray, FixedSizeListArray, PrimitiveArray, VarBinViewArray, extension::ExtensionArrayExt,
		fixed_size_list::FixedSizeListArraySlotsExt,
	},
	dtype::{DType, DecimalDType, NativePType, Nullability, PType, i256},
};

use crate::{
	error::{StoreColumnError, vortex},
	native::{CellMask, WIDE_WIDTH, wide::WideInt},
};

pub(crate) fn nullability(nullable: bool) -> Nullability {
	match nullable {
		true => Nullability::Nullable,
		false => Nullability::NonNullable,
	}
}

pub(crate) fn decimal_dtype(precision: Precision, scale: Scale) -> DecimalDType {
	DecimalDType::new(precision.value(), scale.value() as i8)
}

pub(crate) fn fixed_dtype(width: usize, nullability: Nullability) -> DType {
	DType::FixedSizeList(Arc::new(DType::Primitive(PType::U8, Nullability::NonNullable)), width as u32, nullability)
}

pub(crate) fn put<T: Default>(values: &mut Vec<T>, cell: Option<T>) -> bool {
	let defined = cell.is_some();
	values.push(cell.unwrap_or_default());
	defined
}

pub(crate) fn ordered<T: WideInt>(value: T) -> [u8; WIDE_WIDTH] {
	let mut stored = [0u8; WIDE_WIDTH];
	value.to_ordered(&mut stored);
	stored
}

pub(crate) fn unscaled(decimal: &Decimal, scale: u8) -> Result<i256, ValueError> {
	let rescaled = decimal
		.rescale(scale)
		.ok_or_else(|| internal_error!("decimal {} does not rescale exactly to scale {}", decimal, scale))?;
	Ok(i256::from_le_bytes(rescaled.unscaled().to_le_bytes()))
}

pub(crate) fn encode_any(value: &Value) -> Result<Vec<u8>, ValueError> {
	if let Value::None {
		..
	} = value
	{
		return Err(internal_error!("an Any cell holds a none, which must be a none row instead"));
	}
	to_allocvec(value).map_err(|error| internal_error!("an Any cell does not encode: {}", error))
}

pub(crate) fn decode_any(bytes: &[u8]) -> Result<Value, ValueError> {
	match from_bytes(bytes) {
		Ok(Value::None {
			..
		}) => Err(corrupt("an Any cell holds an encoded none".to_string())),
		Ok(value) => Ok(value),
		Err(error) => Err(corrupt(format!("an Any cell does not decode: {error}"))),
	}
}

pub(crate) fn mismatch(value: &Value, declared: &FieldType) -> ValueError {
	internal_error!("a {} value does not fit a column of type {:?}", value.get_type(), declared.value_type)
}

pub(crate) fn corrupt(reason: String) -> ValueError {
	StoreColumnError::PersistDeserialize {
		reason,
	}
	.into()
}

pub(crate) fn primitive(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<PrimitiveArray, ValueError> {
	array.clone().execute::<PrimitiveArray>(ctx).map_err(|error| vortex("read").into_error(error))
}

pub(crate) fn primitive_values<T: NativePType + ToValue>(
	array: &ArrayRef,
	ctx: &mut ExecutionCtx,
	cells: &CellMask<'_>,
) -> Result<Vec<Value>, ValueError> {
	let storage = primitive(array, ctx)?;
	let values = storage.as_slice::<T>();
	cells.collect(|index| Ok(values[index].to_value()))
}

pub(crate) fn extension_storage(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<PrimitiveArray, ValueError> {
	let extension =
		array.clone().execute::<ExtensionArray>(ctx).map_err(|error| vortex("read").into_error(error))?;
	primitive(extension.storage_array(), ctx)
}

pub(crate) fn fixed_bytes(
	array: &ArrayRef,
	width: usize,
	ctx: &mut ExecutionCtx,
) -> Result<PrimitiveArray, ValueError> {
	let list =
		array.clone().execute::<FixedSizeListArray>(ctx).map_err(|error| vortex("read").into_error(error))?;
	let bytes = primitive(list.elements(), ctx)?;
	if bytes.len() != array.len() * width {
		return Err(corrupt(format!(
			"a {width} byte column of {} rows holds {} bytes",
			array.len(),
			bytes.len()
		)));
	}
	Ok(bytes)
}

pub(crate) fn fixed_at(bytes: &[u8], width: usize, index: usize) -> &[u8] {
	&bytes[index * width..(index + 1) * width]
}

pub(crate) fn uuid_at(bytes: &[u8], index: usize) -> Result<Uuid, ValueError> {
	let cell: [u8; WIDE_WIDTH] = fixed_at(bytes, WIDE_WIDTH, index)
		.try_into()
		.map_err(|_| corrupt("a uuid cell is not 16 bytes".to_string()))?;
	Ok(Uuid::from_bytes(cell))
}

pub(crate) fn binary(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<VarBinViewArray, ValueError> {
	array.clone().execute::<VarBinViewArray>(ctx).map_err(|error| vortex("read").into_error(error))
}

pub(crate) fn text_at(binary: &VarBinViewArray, index: usize) -> Result<String, ValueError> {
	String::from_utf8(binary.bytes_at(index).to_vec())
		.map_err(|error| corrupt(format!("a text cell is not utf8: {error}")))
}
