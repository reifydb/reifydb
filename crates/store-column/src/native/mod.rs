// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ethnum::I256;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		blob::Blob,
		date::Date,
		datetime::DateTime,
		decimal::Decimal,
		digest::Digest,
		duration::Duration,
		enum_variant::EnumVariant,
		identity::IdentityId,
		time::Time,
		uuid::{Uuid4, Uuid7},
		value_type::{ValueType, field::FieldType},
	},
};
use vortex_array::{
	ArrayRef, VortexSessionExecute,
	arrays::{BoolArray, DecimalArray, StructArray, struct_::StructArrayExt},
	dtype::{DType, FieldNames, Nullability, PType, StructFields, ToI256, i256},
	extension::datetime::{Date as DateExtension, Time as TimeExtension, TimeUnit},
	match_each_decimal_value_type,
};
use vortex_session::VortexSession;

use self::dictionary_entry::{DICTIONARY_ENTRY_WIDTH, decode};
use crate::{
	error::vortex,
	native::{
		cells::{
			binary, corrupt, decimal_dtype, decode_any, extension_storage, fixed_at, fixed_bytes,
			fixed_dtype, nullability, primitive, primitive_values, text_at, uuid_at,
		},
		wide::WideInt,
		writer::Cells,
	},
};

mod cells;
mod dictionary_entry;
mod wide;
mod writer;

const WIDE_WIDTH: usize = 16;
const DURATION_FIELDS: [&str; 3] = ["months", "days", "nanos"];

pub struct NativeColumn {
	pub name: String,
	pub ty: ValueType,
	pub field_type: FieldType,
	pub array: ArrayRef,
}

pub fn nullable(field_type: &FieldType) -> bool {
	field_type.optional
}

pub fn with_nullable(field_type: FieldType, nullable: bool) -> FieldType {
	FieldType {
		optional: nullable,
		..field_type
	}
}

pub fn dtype_of(field_type: &FieldType, nullable: bool) -> DType {
	let nullability = nullability(nullable);
	match &field_type.value_type {
		ValueType::Bool => DType::Bool(nullability),
		ValueType::Int8 => DType::Primitive(PType::I8, nullability),
		ValueType::Int16 => DType::Primitive(PType::I16, nullability),
		ValueType::Int32 => DType::Primitive(PType::I32, nullability),
		ValueType::Int64 | ValueType::DateTime => DType::Primitive(PType::I64, nullability),
		ValueType::Uint8 => DType::Primitive(PType::U8, nullability),
		ValueType::Uint16 => DType::Primitive(PType::U16, nullability),
		ValueType::Uint32 => DType::Primitive(PType::U32, nullability),
		ValueType::Uint64 => DType::Primitive(PType::U64, nullability),
		ValueType::Float32 => DType::Primitive(PType::F32, nullability),
		ValueType::Float64 => DType::Primitive(PType::F64, nullability),
		ValueType::Decimal {
			precision,
			scale,
		} => DType::Decimal(decimal_dtype(*precision, *scale), nullability),
		ValueType::Date => DType::Extension(DateExtension::new(TimeUnit::Days, nullability).erased()),
		ValueType::Time => DType::Extension(TimeExtension::new(TimeUnit::Nanoseconds, nullability).erased()),
		ValueType::Duration => DType::Struct(
			StructFields::new(
				FieldNames::from(DURATION_FIELDS.to_vec()),
				vec![
					DType::Primitive(PType::I32, Nullability::NonNullable),
					DType::Primitive(PType::I32, Nullability::NonNullable),
					DType::Primitive(PType::I64, Nullability::NonNullable),
				],
			),
			nullability,
		),
		ValueType::Int128
		| ValueType::Uint128
		| ValueType::Uuid4
		| ValueType::Uuid7
		| ValueType::IdentityId => fixed_dtype(WIDE_WIDTH, nullability),
		ValueType::DictionaryId(_) => fixed_dtype(DICTIONARY_ENTRY_WIDTH, nullability),
		ValueType::Utf8
		| ValueType::Enum(_)
		| ValueType::Blob
		| ValueType::Any
		| ValueType::List(_)
		| ValueType::Record(_)
		| ValueType::Tuple(_)
		| ValueType::Digest {
			..
		} => DType::Binary(nullability),
	}
}

pub struct ColumnWriter {
	bare: ValueType,
	declared: FieldType,
	nullable: bool,
	valid: Vec<bool>,
	cells: Cells,
}

pub fn column_values(
	array: &ArrayRef,
	field_type: &FieldType,
	session: &VortexSession,
) -> Result<Vec<Value>, ValueError> {
	let len = array.len();
	let bare = field_type.value_type.clone();
	let mut ctx = session.create_execution_ctx();
	let mask = array
		.validity()
		.map_err(|error| vortex("read").into_error(error))?
		.execute_mask(len, &mut ctx)
		.map_err(|error| vortex("read").into_error(error))?;
	let valid: Vec<bool> = (0..len).map(|index| mask.value(index)).collect();
	let none = Value::None {
		inner: bare.clone(),
	};
	let cells = CellMask {
		valid: &valid,
		none: &none,
	};
	match &bare {
		ValueType::Bool => {
			let bits = array
				.clone()
				.execute::<BoolArray>(&mut ctx)
				.map_err(|error| vortex("read").into_error(error))?
				.into_bit_buffer();
			cells.collect(|index| Ok(Value::Bool(bits.value(index))))
		}
		ValueType::Int8 => primitive_values::<i8>(array, &mut ctx, &cells),
		ValueType::Int16 => primitive_values::<i16>(array, &mut ctx, &cells),
		ValueType::Int32 => primitive_values::<i32>(array, &mut ctx, &cells),
		ValueType::Int64 => primitive_values::<i64>(array, &mut ctx, &cells),
		ValueType::Uint8 => primitive_values::<u8>(array, &mut ctx, &cells),
		ValueType::Uint16 => primitive_values::<u16>(array, &mut ctx, &cells),
		ValueType::Uint32 => primitive_values::<u32>(array, &mut ctx, &cells),
		ValueType::Uint64 => primitive_values::<u64>(array, &mut ctx, &cells),
		ValueType::Float32 => primitive_values::<f32>(array, &mut ctx, &cells),
		ValueType::Float64 => primitive_values::<f64>(array, &mut ctx, &cells),
		ValueType::Date => {
			let storage = extension_storage(array, &mut ctx)?;
			let days = storage.as_slice::<i32>();
			cells.collect(|index| {
				Date::from_days_since_epoch(days[index])
					.map(Value::Date)
					.ok_or_else(|| corrupt(format!("{} days is not a date", days[index])))
			})
		}
		ValueType::DateTime => {
			let storage = primitive(array, &mut ctx)?;
			let nanos = storage.as_slice::<i64>();
			cells.collect(|index| Ok(Value::DateTime(DateTime::from_nanos(nanos[index]))))
		}
		ValueType::Time => {
			let storage = extension_storage(array, &mut ctx)?;
			let nanos = storage.as_slice::<i64>();
			cells.collect(|index| {
				Time::from_nanos_since_midnight(nanos[index] as u64).map(Value::Time).ok_or_else(|| {
					corrupt(format!("{} nanoseconds is not a time of day", nanos[index]))
				})
			})
		}
		ValueType::Duration => {
			let parts = array
				.clone()
				.execute::<StructArray>(&mut ctx)
				.map_err(|error| vortex("read").into_error(error))?;
			let months = primitive(parts.unmasked_field(0), &mut ctx)?;
			let days = primitive(parts.unmasked_field(1), &mut ctx)?;
			let nanos = primitive(parts.unmasked_field(2), &mut ctx)?;
			let (months, days, nanos) =
				(months.as_slice::<i32>(), days.as_slice::<i32>(), nanos.as_slice::<i64>());
			cells.collect(|index| {
				Ok(Value::Duration(Duration::new(months[index], days[index], nanos[index])?))
			})
		}
		ValueType::Int128 => {
			let storage = fixed_bytes(array, WIDE_WIDTH, &mut ctx)?;
			let bytes = storage.as_slice::<u8>();
			cells.collect(|index| Ok(Value::Int128(i128::from_ordered(fixed_at(bytes, WIDE_WIDTH, index)))))
		}
		ValueType::Uint128 => {
			let storage = fixed_bytes(array, WIDE_WIDTH, &mut ctx)?;
			let bytes = storage.as_slice::<u8>();
			cells.collect(|index| {
				Ok(Value::Uint128(u128::from_ordered(fixed_at(bytes, WIDE_WIDTH, index))))
			})
		}
		ValueType::Uuid4 => {
			let storage = fixed_bytes(array, WIDE_WIDTH, &mut ctx)?;
			let bytes = storage.as_slice::<u8>();
			cells.collect(|index| Ok(Value::Uuid4(Uuid4(uuid_at(bytes, index)?))))
		}
		ValueType::Uuid7 => {
			let storage = fixed_bytes(array, WIDE_WIDTH, &mut ctx)?;
			let bytes = storage.as_slice::<u8>();
			cells.collect(|index| Ok(Value::Uuid7(Uuid7(uuid_at(bytes, index)?))))
		}
		ValueType::IdentityId => {
			let storage = fixed_bytes(array, WIDE_WIDTH, &mut ctx)?;
			let bytes = storage.as_slice::<u8>();
			cells.collect(|index| Ok(Value::IdentityId(IdentityId(Uuid7(uuid_at(bytes, index)?)))))
		}
		ValueType::DictionaryId(decoded) => {
			let storage = fixed_bytes(array, DICTIONARY_ENTRY_WIDTH, &mut ctx)?;
			let bytes = storage.as_slice::<u8>();
			cells.collect(|index| {
				let mut entry: [u8; DICTIONARY_ENTRY_WIDTH] =
					fixed_at(bytes, DICTIONARY_ENTRY_WIDTH, index).try_into().map_err(|_| {
						corrupt("a dictionary entry is not 17 bytes".to_string())
					})?;
				entry.reverse();
				Ok(decode(&entry).to_value(decoded.clone()))
			})
		}
		ValueType::Decimal {
			precision,
			scale,
		} => {
			let decimals = array
				.clone()
				.execute::<DecimalArray>(&mut ctx)
				.map_err(|error| vortex("read").into_error(error))?;
			let unscaled = match_each_decimal_value_type!(decimals.values_type(), |T| {
				decimals.buffer::<T>()
					.iter()
					.map(|value| value.to_i256())
					.collect::<Option<Vec<i256>>>()
			})
			.ok_or_else(|| corrupt("a decimal does not widen to 256 bits".to_string()))?;
			cells.collect(|index| {
				Decimal::from_parts(
					I256::from_le_bytes(unscaled[index].to_le_bytes()),
					scale.value(),
					*precision,
				)
				.map(Value::Decimal)
				.ok_or_else(|| {
					corrupt(format!(
						"{} is not a decimal({}, {})",
						unscaled[index],
						precision.value(),
						scale.value()
					))
				})
			})
		}
		ValueType::Utf8 => {
			let binary = binary(array, &mut ctx)?;
			cells.collect(|index| Ok(Value::Utf8(text_at(&binary, index)?)))
		}
		ValueType::Enum(name) => {
			let binary = binary(array, &mut ctx)?;
			cells.collect(|index| {
				Ok(Value::Enum(EnumVariant::new(name.as_str(), text_at(&binary, index)?), name.clone()))
			})
		}
		ValueType::Blob => {
			let binary = binary(array, &mut ctx)?;
			cells.collect(|index| Ok(Value::Blob(Blob::new(binary.bytes_at(index).to_vec()))))
		}
		ValueType::Digest {
			..
		} => {
			let binary = binary(array, &mut ctx)?;
			cells.collect(|index| {
				Digest::decode(&binary.bytes_at(index))
					.map(|digest| Value::Digest(Box::new(digest)))
					.map_err(|error| corrupt(format!("a digest does not decode: {error:?}")))
			})
		}
		ValueType::Any | ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_) => {
			let binary = binary(array, &mut ctx)?;
			cells.collect(|index| {
				let value = decode_any(&binary.bytes_at(index))?;
				Ok(match field_type.value_type {
					ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_) => value,
					_ => Value::Any(Box::new(value)),
				})
			})
		}
	}
}

struct CellMask<'a> {
	valid: &'a [bool],
	none: &'a Value,
}

impl CellMask<'_> {
	fn collect(&self, mut cell: impl FnMut(usize) -> Result<Value, ValueError>) -> Result<Vec<Value>, ValueError> {
		self.valid
			.iter()
			.enumerate()
			.map(|(index, valid)| match valid {
				true => cell(index),
				false => Ok(self.none.clone()),
			})
			.collect()
	}
}
