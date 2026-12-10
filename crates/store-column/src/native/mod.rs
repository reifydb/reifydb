// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

mod dictionary_entry;
mod wide;

use std::sync::Arc;

use ethnum::I256;
use postcard::{from_bytes, to_allocvec};
use reifydb_codec::row::view::{Row, RowOverlayIndex, RowSlot};
use reifydb_core::internal_error;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		blob::Blob,
		constraint::{precision::Precision, scale::Scale},
		date::Date,
		datetime::DateTime,
		decimal::{Decimal, unscaled::DECIMAL128_MAX_PRECISION},
		digest::Digest,
		duration::Duration,
		enum_variant::EnumVariant,
		identity::IdentityId,
		time::Time,
		to_value::ToValue,
		uuid::{Uuid4, Uuid7},
		value_type::{ValueType, field::FieldType},
	},
};
use uuid::Uuid;
use vortex_array::{
	ArrayRef, ExecutionCtx, IntoArray, VortexSessionExecute,
	arrays::{
		BoolArray, DecimalArray, ExtensionArray, FixedSizeListArray, NullArray, PrimitiveArray, StructArray,
		TemporalArray, VarBinViewArray, extension::ExtensionArrayExt,
		fixed_size_list::FixedSizeListArraySlotsExt, struct_::StructArrayExt,
	},
	dtype::{DType, DecimalDType, FieldNames, NativePType, Nullability, PType, StructFields, ToI256, i256},
	extension::datetime::{Date as DateExtension, Time as TimeExtension, TimeUnit},
	match_each_decimal_value_type,
	validity::Validity,
};
use vortex_buffer::{BitBuffer, Buffer};
use vortex_session::VortexSession;

use self::{
	dictionary_entry::{DICTIONARY_ENTRY_WIDTH, decode, encode},
	wide::WideInt,
};
use crate::error::{StoreColumnError, vortex};

const WIDE_WIDTH: usize = 16;

const DURATION_FIELDS: [&str; 3] = ["months", "days", "nanos"];

pub struct NativeColumn {
	pub name: String,
	pub ty: ValueType,
	pub field_type: FieldType,
	pub array: ArrayRef,
}

pub fn nullable(field_type: &FieldType) -> bool {
	matches!(field_type.value_type, None | Some(ValueType::Option(_)))
}

pub fn with_nullable(field_type: FieldType, nullable: bool) -> FieldType {
	let value_type = field_type.value_type.clone().map(|value_type| match (value_type, nullable) {
		(ValueType::Option(inner), false) => *inner,
		(ValueType::Option(inner), true) => ValueType::Option(inner),
		(bare, true) => ValueType::Option(Box::new(bare)),
		(bare, false) => bare,
	});
	FieldType {
		value_type,
		..field_type
	}
}

pub fn dtype_of(field_type: &FieldType, nullable: bool) -> DType {
	let nullability = nullability(nullable);
	let Some(bare) = bare(field_type) else {
		return DType::Null;
	};
	match bare {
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
		ValueType::DictionaryId => fixed_dtype(DICTIONARY_ENTRY_WIDTH, nullability),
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
		ValueType::Option(_) => panic!("a nested Option has no stored dtype, found {field_type:?}"),
	}
}

enum Cells {
	Null,
	Bool(Vec<bool>),
	Int8(Vec<i8>),
	Int16(Vec<i16>),
	Int32(Vec<i32>),
	Int64(Vec<i64>),
	Uint8(Vec<u8>),
	Uint16(Vec<u16>),
	Uint32(Vec<u32>),
	Uint64(Vec<u64>),
	Float32(Vec<f32>),
	Float64(Vec<f64>),
	Date(Vec<i32>),
	DateTime(Vec<i64>),
	Time(Vec<i64>),
	Duration {
		months: Vec<i32>,
		days: Vec<i32>,
		nanos: Vec<i64>,
	},
	Fixed {
		width: usize,
		bytes: Vec<u8>,
	},
	Decimal128 {
		decimal: DecimalDType,
		scale: u8,
		values: Vec<i128>,
	},
	Decimal256 {
		decimal: DecimalDType,
		scale: u8,
		values: Vec<i256>,
	},
	Binary(Vec<Option<Vec<u8>>>),
}

pub struct ColumnWriter {
	bare: Option<ValueType>,
	declared: FieldType,
	nullable: bool,
	valid: Vec<bool>,
	cells: Cells,
}

impl ColumnWriter {
	pub fn new(field_type: &FieldType) -> Self {
		let bare = bare(field_type).cloned();
		let cells = match &bare {
			None => Cells::Null,
			Some(ValueType::Bool) => Cells::Bool(Vec::new()),
			Some(ValueType::Int8) => Cells::Int8(Vec::new()),
			Some(ValueType::Int16) => Cells::Int16(Vec::new()),
			Some(ValueType::Int32) => Cells::Int32(Vec::new()),
			Some(ValueType::Int64) => Cells::Int64(Vec::new()),
			Some(ValueType::Uint8) => Cells::Uint8(Vec::new()),
			Some(ValueType::Uint16) => Cells::Uint16(Vec::new()),
			Some(ValueType::Uint32) => Cells::Uint32(Vec::new()),
			Some(ValueType::Uint64) => Cells::Uint64(Vec::new()),
			Some(ValueType::Float32) => Cells::Float32(Vec::new()),
			Some(ValueType::Float64) => Cells::Float64(Vec::new()),
			Some(ValueType::Date) => Cells::Date(Vec::new()),
			Some(ValueType::DateTime) => Cells::DateTime(Vec::new()),
			Some(ValueType::Time) => Cells::Time(Vec::new()),
			Some(ValueType::Duration) => Cells::Duration {
				months: Vec::new(),
				days: Vec::new(),
				nanos: Vec::new(),
			},
			Some(
				ValueType::Int128
				| ValueType::Uint128
				| ValueType::Uuid4
				| ValueType::Uuid7
				| ValueType::IdentityId,
			) => Cells::Fixed {
				width: WIDE_WIDTH,
				bytes: Vec::new(),
			},
			Some(ValueType::DictionaryId) => Cells::Fixed {
				width: DICTIONARY_ENTRY_WIDTH,
				bytes: Vec::new(),
			},
			Some(ValueType::Decimal {
				precision,
				scale,
			}) => {
				let decimal = decimal_dtype(*precision, *scale);
				match precision.value() <= DECIMAL128_MAX_PRECISION {
					true => Cells::Decimal128 {
						decimal,
						scale: scale.value(),
						values: Vec::new(),
					},
					false => Cells::Decimal256 {
						decimal,
						scale: scale.value(),
						values: Vec::new(),
					},
				}
			}
			Some(
				ValueType::Utf8
				| ValueType::Enum(_)
				| ValueType::Blob
				| ValueType::Any
				| ValueType::List(_)
				| ValueType::Record(_)
				| ValueType::Tuple(_)
				| ValueType::Digest {
					..
				},
			) => Cells::Binary(Vec::new()),
			Some(ValueType::Option(_)) => {
				panic!("a nested Option has no column writer, found {field_type:?}")
			}
		};
		Self {
			bare,
			declared: field_type.clone(),
			nullable: nullable(field_type),
			valid: Vec::new(),
			cells,
		}
	}

	pub fn append(&mut self, row: &Row, slot: RowSlot) -> Result<(), ValueError> {
		let defined = match &mut self.cells {
			Cells::Null => match row.value(slot) {
				Value::None {
					..
				} => false,
				value => return Err(mismatch(&value, &self.declared)),
			},
			Cells::Bool(values) => put(values, row.bool(slot)),
			Cells::Int8(values) => put(values, row.i8(slot)),
			Cells::Int16(values) => put(values, row.i16(slot)),
			Cells::Int32(values) => put(values, row.i32(slot)),
			Cells::Int64(values) => put(values, row.i64(slot)),
			Cells::Uint8(values) => put(values, row.u8(slot)),
			Cells::Uint16(values) => put(values, row.u16(slot)),
			Cells::Uint32(values) => put(values, row.u32(slot)),
			Cells::Uint64(values) => put(values, row.u64(slot)),
			Cells::Float32(values) => put(values, row.f32(slot)),
			Cells::Float64(values) => put(values, row.f64(slot)),
			Cells::Date(values) => put(values, row.date(slot).map(|date| date.to_days_since_epoch())),
			Cells::DateTime(values) => put(values, row.datetime(slot).map(|instant| instant.to_nanos())),
			Cells::Time(values) => {
				put(values, row.time(slot).map(|time| time.to_nanos_since_midnight() as i64))
			}
			Cells::Duration {
				months,
				days,
				nanos,
			} => {
				let duration = row.duration(slot);
				put(months, duration.map(|duration| duration.get_months()));
				put(days, duration.map(|duration| duration.get_days()));
				put(nanos, duration.map(|duration| duration.get_nanos()))
			}
			Cells::Fixed {
				width,
				bytes,
			} => {
				let cell = match &self.bare {
					Some(ValueType::Int128) => row.i128(slot).map(|value| ordered(value).to_vec()),
					Some(ValueType::Uint128) => row.u128(slot).map(|value| ordered(value).to_vec()),
					Some(ValueType::Uuid4) => {
						row.uuid4(slot).map(|value| value.as_bytes().to_vec())
					}
					Some(ValueType::Uuid7) => {
						row.uuid7(slot).map(|value| value.as_bytes().to_vec())
					}
					Some(ValueType::IdentityId) => {
						row.identity_id(slot).map(|value| value.as_bytes().to_vec())
					}
					_ => row.dictionary_id(slot).map(|entry| {
						let mut stored = encode(entry);
						stored.reverse();
						stored.to_vec()
					}),
				};
				match cell {
					Some(cell) => {
						bytes.extend_from_slice(&cell);
						true
					}
					None => {
						bytes.resize(bytes.len() + *width, 0);
						false
					}
				}
			}
			Cells::Decimal128 {
				scale,
				values,
				..
			} => match row.decimal(slot) {
				Some(decimal) => {
					let unscaled = unscaled(&decimal, *scale)?;
					values.push(unscaled.maybe_i128().ok_or_else(|| {
						internal_error!("decimal {} does not fit a 128 bit column", decimal)
					})?);
					true
				}
				None => {
					values.push(0);
					false
				}
			},
			Cells::Decimal256 {
				scale,
				values,
				..
			} => match row.decimal(slot) {
				Some(decimal) => {
					values.push(unscaled(&decimal, *scale)?);
					true
				}
				None => {
					values.push(i256::from_i128(0));
					false
				}
			},
			Cells::Binary(values) => {
				let cell = match &self.bare {
					Some(ValueType::Utf8) => row.utf8(slot).map(|text| text.as_bytes().to_vec()),
					Some(ValueType::Blob) => row.blob(slot).map(<[u8]>::to_vec),
					Some(ValueType::Enum(_)) => match row.value(slot) {
						Value::None {
							..
						} => None,
						Value::Enum(variant) => Some(variant.variant.into_bytes()),
						Value::Utf8(text) => Some(text.into_bytes()),
						value => return Err(mismatch(&value, &self.declared)),
					},
					Some(ValueType::Digest {
						..
					}) => match row.value(slot) {
						Value::None {
							..
						} => None,
						Value::Digest(digest) => Some(digest.encode()),
						value => return Err(mismatch(&value, &self.declared)),
					},
					_ => match row.value(slot) {
						Value::None {
							..
						} => None,
						Value::Any(inner) => Some(encode_any(&inner)?),
						value => Some(encode_any(&value)?),
					},
				};
				let defined = cell.is_some();
				values.push(cell);
				defined
			}
		};
		if !defined && !self.nullable {
			return Err(internal_error!(
				"a column of type {:?} holds a none but is not optional",
				self.declared
			));
		}
		self.valid.push(defined);
		Ok(())
	}

	pub fn append_value(&mut self, value: Value) -> Result<(), ValueError> {
		let row = Row::new(Default::default(), [value].into_iter().collect());
		self.append(&row, RowSlot::Overlay(RowOverlayIndex::FIRST))
	}

	pub fn finish(self) -> ArrayRef {
		let len = self.valid.len();
		let validity = match self.nullable {
			true => Validity::from_bit_buffer(BitBuffer::from_iter(self.valid), Nullability::Nullable),
			false => Validity::NonNullable,
		};
		match self.cells {
			Cells::Null => NullArray::new(len).into_array(),
			Cells::Bool(values) => BoolArray::new(BitBuffer::from_iter(values), validity).into_array(),
			Cells::Int8(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Int16(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Int32(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Int64(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Uint8(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Uint16(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Uint32(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Uint64(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Float32(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Float64(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Date(values) => TemporalArray::new_date(
				PrimitiveArray::new(values, validity).into_array(),
				TimeUnit::Days,
			)
			.into_array(),
			Cells::DateTime(values) => PrimitiveArray::new(values, validity).into_array(),
			Cells::Time(values) => TemporalArray::new_time(
				PrimitiveArray::new(values, validity).into_array(),
				TimeUnit::Nanoseconds,
			)
			.into_array(),
			Cells::Duration {
				months,
				days,
				nanos,
			} => StructArray::new(
				FieldNames::from(DURATION_FIELDS.to_vec()),
				[
					PrimitiveArray::new(months, Validity::NonNullable).into_array(),
					PrimitiveArray::new(days, Validity::NonNullable).into_array(),
					PrimitiveArray::new(nanos, Validity::NonNullable).into_array(),
				],
				len,
				validity,
			)
			.into_array(),
			Cells::Fixed {
				width,
				bytes,
			} => FixedSizeListArray::new(
				PrimitiveArray::new(bytes, Validity::NonNullable).into_array(),
				width as u32,
				validity,
				len,
			)
			.into_array(),
			Cells::Decimal128 {
				decimal,
				values,
				..
			} => DecimalArray::new(Buffer::from(values), decimal, validity).into_array(),
			Cells::Decimal256 {
				decimal,
				values,
				..
			} => DecimalArray::new(Buffer::from(values), decimal, validity).into_array(),
			Cells::Binary(values) => {
				VarBinViewArray::from_iter(values, DType::Binary(nullability(self.nullable)))
					.into_array()
			}
		}
	}
}

pub fn column_values(
	array: &ArrayRef,
	field_type: &FieldType,
	session: &VortexSession,
) -> Result<Vec<Value>, ValueError> {
	let len = array.len();
	let Some(bare) = bare(field_type).cloned() else {
		return Ok(vec![Value::none(); len]);
	};
	let mut ctx = session.create_execution_ctx();
	let mask = array.validity().map_err(vortex("read"))?.execute_mask(len, &mut ctx).map_err(vortex("read"))?;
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
			let bits =
				array.clone().execute::<BoolArray>(&mut ctx).map_err(vortex("read"))?.into_bit_buffer();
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
			let parts = array.clone().execute::<StructArray>(&mut ctx).map_err(vortex("read"))?;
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
		ValueType::DictionaryId => {
			let storage = fixed_bytes(array, DICTIONARY_ENTRY_WIDTH, &mut ctx)?;
			let bytes = storage.as_slice::<u8>();
			cells.collect(|index| {
				let mut entry: [u8; DICTIONARY_ENTRY_WIDTH] =
					fixed_at(bytes, DICTIONARY_ENTRY_WIDTH, index).try_into().map_err(|_| {
						corrupt("a dictionary entry is not 17 bytes".to_string())
					})?;
				entry.reverse();
				Ok(Value::DictionaryId(decode(&entry)))
			})
		}
		ValueType::Decimal {
			scale,
			..
		} => {
			let decimals = array.clone().execute::<DecimalArray>(&mut ctx).map_err(vortex("read"))?;
			let unscaled = match_each_decimal_value_type!(decimals.values_type(), |T| {
				decimals.buffer::<T>()
					.iter()
					.map(|value| value.to_i256())
					.collect::<Option<Vec<i256>>>()
			})
			.ok_or_else(|| corrupt("a decimal does not widen to 256 bits".to_string()))?;
			cells.collect(|index| {
				Decimal::from_parts(I256::from_le_bytes(unscaled[index].to_le_bytes()), scale.value())
					.map(Value::Decimal)
					.ok_or_else(|| {
						corrupt(format!(
							"{} is not a decimal of scale {}",
							unscaled[index],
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
			cells.collect(|index| Ok(Value::Enum(EnumVariant::new(name.clone(), text_at(&binary, index)?))))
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
				Ok(match field_type.declared_type {
					Some(ValueType::List(_) | ValueType::Record(_) | ValueType::Tuple(_)) => value,
					_ => Value::Any(Box::new(value)),
				})
			})
		}
		ValueType::Option(_) => panic!("a nested Option has no stored dtype, found {field_type:?}"),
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

fn bare(field_type: &FieldType) -> Option<&ValueType> {
	field_type.value_type.as_ref().map(|value_type| match value_type {
		ValueType::Option(inner) => inner.as_ref(),
		other => other,
	})
}

fn nullability(nullable: bool) -> Nullability {
	match nullable {
		true => Nullability::Nullable,
		false => Nullability::NonNullable,
	}
}

fn decimal_dtype(precision: Precision, scale: Scale) -> DecimalDType {
	DecimalDType::new(precision.value(), scale.value() as i8)
}

fn fixed_dtype(width: usize, nullability: Nullability) -> DType {
	DType::FixedSizeList(Arc::new(DType::Primitive(PType::U8, Nullability::NonNullable)), width as u32, nullability)
}

fn put<T: Default>(values: &mut Vec<T>, cell: Option<T>) -> bool {
	let defined = cell.is_some();
	values.push(cell.unwrap_or_default());
	defined
}

fn ordered<T: WideInt>(value: T) -> [u8; WIDE_WIDTH] {
	let mut stored = [0u8; WIDE_WIDTH];
	value.to_ordered(&mut stored);
	stored
}

fn unscaled(decimal: &Decimal, scale: u8) -> Result<i256, ValueError> {
	let rescaled = decimal
		.rescale(scale)
		.ok_or_else(|| internal_error!("decimal {} does not rescale exactly to scale {}", decimal, scale))?;
	Ok(i256::from_le_bytes(rescaled.unscaled().to_le_bytes()))
}

fn encode_any(value: &Value) -> Result<Vec<u8>, ValueError> {
	if let Value::None {
		..
	} = value
	{
		return Err(internal_error!("an Any cell holds a none, which must be a none row instead"));
	}
	to_allocvec(value).map_err(|error| internal_error!("an Any cell does not encode: {}", error))
}

fn decode_any(bytes: &[u8]) -> Result<Value, ValueError> {
	match from_bytes(bytes) {
		Ok(Value::None {
			..
		}) => Err(corrupt("an Any cell holds an encoded none".to_string())),
		Ok(value) => Ok(value),
		Err(error) => Err(corrupt(format!("an Any cell does not decode: {error}"))),
	}
}

fn mismatch(value: &Value, declared: &FieldType) -> ValueError {
	internal_error!("a {} value does not fit a column of type {:?}", value.get_type(), declared.value_type)
}

fn corrupt(reason: String) -> ValueError {
	StoreColumnError::PersistDeserialize {
		reason,
	}
	.into()
}

fn primitive(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<PrimitiveArray, ValueError> {
	array.clone().execute::<PrimitiveArray>(ctx).map_err(vortex("read"))
}

fn primitive_values<T: NativePType + ToValue>(
	array: &ArrayRef,
	ctx: &mut ExecutionCtx,
	cells: &CellMask<'_>,
) -> Result<Vec<Value>, ValueError> {
	let storage = primitive(array, ctx)?;
	let values = storage.as_slice::<T>();
	cells.collect(|index| Ok(values[index].to_value()))
}

fn extension_storage(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<PrimitiveArray, ValueError> {
	let extension = array.clone().execute::<ExtensionArray>(ctx).map_err(vortex("read"))?;
	primitive(extension.storage_array(), ctx)
}

fn fixed_bytes(array: &ArrayRef, width: usize, ctx: &mut ExecutionCtx) -> Result<PrimitiveArray, ValueError> {
	let list = array.clone().execute::<FixedSizeListArray>(ctx).map_err(vortex("read"))?;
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

fn fixed_at(bytes: &[u8], width: usize, index: usize) -> &[u8] {
	&bytes[index * width..(index + 1) * width]
}

fn uuid_at(bytes: &[u8], index: usize) -> Result<Uuid, ValueError> {
	let cell: [u8; WIDE_WIDTH] = fixed_at(bytes, WIDE_WIDTH, index)
		.try_into()
		.map_err(|_| corrupt("a uuid cell is not 16 bytes".to_string()))?;
	Ok(Uuid::from_bytes(cell))
}

fn binary(array: &ArrayRef, ctx: &mut ExecutionCtx) -> Result<VarBinViewArray, ValueError> {
	array.clone().execute::<VarBinViewArray>(ctx).map_err(vortex("read"))
}

fn text_at(binary: &VarBinViewArray, index: usize) -> Result<String, ValueError> {
	String::from_utf8(binary.bytes_at(index).to_vec())
		.map_err(|error| corrupt(format!("a text cell is not utf8: {error}")))
}
