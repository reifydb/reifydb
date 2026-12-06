// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{any::TypeId, borrow::Cow, mem, num, num::IntErrorKind, ptr, str::FromStr};

use crate::{
	error::{TypeError, ValueError},
	fragment::Fragment,
	value::{
		is::{IsFloat, IsInt, IsUint},
		value_type::ValueType,
	},
};

pub fn parse_primitive_int<T>(fragment: Fragment) -> Result<T, ValueError>
where
	T: IsInt + 'static,
{
	if TypeId::of::<T>() == TypeId::of::<i8>() {
		Ok(cast::<T, i8>(parse_i8(fragment)?))
	} else if TypeId::of::<T>() == TypeId::of::<i16>() {
		Ok(cast::<T, i16>(parse_i16(fragment)?))
	} else if TypeId::of::<T>() == TypeId::of::<i32>() {
		Ok(cast::<T, i32>(parse_i32(fragment)?))
	} else if TypeId::of::<T>() == TypeId::of::<i64>() {
		Ok(cast::<T, i64>(parse_i64(fragment)?))
	} else if TypeId::of::<T>() == TypeId::of::<i128>() {
		Ok(cast::<T, i128>(parse_i128(fragment)?))
	} else {
		unreachable!();
	}
}

pub fn parse_primitive_uint<T>(fragment: Fragment) -> Result<T, ValueError>
where
	T: IsUint + 'static,
{
	if TypeId::of::<T>() == TypeId::of::<u8>() {
		Ok(cast::<T, u8>(parse_u8(fragment)?))
	} else if TypeId::of::<T>() == TypeId::of::<u16>() {
		Ok(cast::<T, u16>(parse_u16(fragment)?))
	} else if TypeId::of::<T>() == TypeId::of::<u32>() {
		Ok(cast::<T, u32>(parse_u32(fragment)?))
	} else if TypeId::of::<T>() == TypeId::of::<u64>() {
		Ok(cast::<T, u64>(parse_u64(fragment)?))
	} else if TypeId::of::<T>() == TypeId::of::<u128>() {
		Ok(cast::<T, u128>(parse_u128(fragment)?))
	} else {
		unreachable!();
	}
}

pub fn parse_float<T>(fragment: Fragment) -> Result<T, ValueError>
where
	T: IsFloat + 'static,
{
	if fragment.text().to_lowercase().contains("nan") {
		return Err(TypeError::NanNotAllowed.into());
	}

	if TypeId::of::<T>() == TypeId::of::<f32>() {
		Ok(cast::<T, f32>(parse_f32(fragment.clone())?))
	} else if TypeId::of::<T>() == TypeId::of::<f64>() {
		Ok(cast::<T, f64>(parse_f64(fragment)?))
	} else {
		unreachable!();
	}
}

fn cast_float_to_int<T: 'static>(f: f64) -> T {
	if TypeId::of::<T>() == TypeId::of::<i8>() {
		cast::<T, i8>(f as i8)
	} else if TypeId::of::<T>() == TypeId::of::<i16>() {
		cast::<T, i16>(f as i16)
	} else if TypeId::of::<T>() == TypeId::of::<i32>() {
		cast::<T, i32>(f as i32)
	} else if TypeId::of::<T>() == TypeId::of::<i64>() {
		cast::<T, i64>(f as i64)
	} else if TypeId::of::<T>() == TypeId::of::<i128>() {
		cast::<T, i128>(f as i128)
	} else if TypeId::of::<T>() == TypeId::of::<u8>() {
		cast::<T, u8>(f as u8)
	} else if TypeId::of::<T>() == TypeId::of::<u16>() {
		cast::<T, u16>(f as u16)
	} else if TypeId::of::<T>() == TypeId::of::<u32>() {
		cast::<T, u32>(f as u32)
	} else if TypeId::of::<T>() == TypeId::of::<u64>() {
		cast::<T, u64>(f as u64)
	} else if TypeId::of::<T>() == TypeId::of::<u128>() {
		cast::<T, u128>(f as u128)
	} else {
		unreachable!()
	}
}

fn cast<T: 'static, U: 'static>(v: U) -> T {
	assert_eq!(TypeId::of::<T>(), TypeId::of::<U>());

	let v = mem::ManuallyDrop::new(v);
	// SAFETY: the TypeId assertion proves T and U are the same type, so the read sees a valid, aligned T, and
	// ManuallyDrop stops the source being dropped as well.
	unsafe { ptr::read(&*v as *const U as *const T) }
}

trait TypeInfo {
	fn type_enum() -> ValueType;
}

impl TypeInfo for i8 {
	fn type_enum() -> ValueType {
		ValueType::Int8
	}
}
impl TypeInfo for i16 {
	fn type_enum() -> ValueType {
		ValueType::Int16
	}
}
impl TypeInfo for i32 {
	fn type_enum() -> ValueType {
		ValueType::Int32
	}
}
impl TypeInfo for i64 {
	fn type_enum() -> ValueType {
		ValueType::Int64
	}
}
impl TypeInfo for i128 {
	fn type_enum() -> ValueType {
		ValueType::Int128
	}
}
impl TypeInfo for u8 {
	fn type_enum() -> ValueType {
		ValueType::Uint8
	}
}
impl TypeInfo for u16 {
	fn type_enum() -> ValueType {
		ValueType::Uint16
	}
}
impl TypeInfo for u32 {
	fn type_enum() -> ValueType {
		ValueType::Uint32
	}
}
impl TypeInfo for u64 {
	fn type_enum() -> ValueType {
		ValueType::Uint64
	}
}
impl TypeInfo for u128 {
	fn type_enum() -> ValueType {
		ValueType::Uint128
	}
}
impl TypeInfo for f32 {
	fn type_enum() -> ValueType {
		ValueType::Float32
	}
}
impl TypeInfo for f64 {
	fn type_enum() -> ValueType {
		ValueType::Float64
	}
}

#[inline]
fn parse_signed_generic<T>(fragment: Fragment) -> Result<T, ValueError>
where
	T: FromStr<Err = num::ParseIntError> + TypeInfo + 'static,
{
	let raw_value = fragment.text();

	let needs_trimming = raw_value.as_bytes().first().is_some_and(|&b| b.is_ascii_whitespace())
		|| raw_value.as_bytes().last().is_some_and(|&b| b.is_ascii_whitespace());
	let has_underscores = raw_value.as_bytes().contains(&b'_');

	let value = match (needs_trimming, has_underscores) {
		(false, false) => Cow::Borrowed(raw_value),

		(true, false) => Cow::Borrowed(raw_value.trim()),
		(false, true) => Cow::Owned(raw_value.replace('_', "")),
		(true, true) => Cow::Owned(raw_value.trim().replace('_', "")),
	};

	if value.is_empty() {
		return Err(TypeError::InvalidNumberFormat {
			target: T::type_enum(),
			fragment,
		}
		.into());
	}

	match value.parse::<T>() {
		Ok(v) => Ok(v),
		Err(err) => match err.kind() {
			IntErrorKind::Empty => Err(TypeError::InvalidNumberFormat {
				target: T::type_enum(),
				fragment,
			}
			.into()),
			IntErrorKind::InvalidDigit => {
				if let Ok(f) = value.parse::<f64>() {
					let truncated = f.trunc();
					let type_enum = T::type_enum();
					let in_range = match type_enum {
						ValueType::Int8 => {
							truncated >= i8::MIN as f64 && truncated <= i8::MAX as f64
						}
						ValueType::Int16 => {
							truncated >= i16::MIN as f64 && truncated <= i16::MAX as f64
						}
						ValueType::Int32 => {
							truncated >= i32::MIN as f64 && truncated <= i32::MAX as f64
						}
						ValueType::Int64 => {
							truncated >= i64::MIN as f64 && truncated <= i64::MAX as f64
						}
						ValueType::Int128 => {
							truncated >= i128::MIN as f64 && truncated <= i128::MAX as f64
						}
						_ => false,
					};
					if in_range {
						Ok(cast_float_to_int::<T>(truncated))
					} else {
						Err(TypeError::NumberOutOfRange {
							target: type_enum,
							fragment,
							descriptor: None,
						}
						.into())
					}
				} else {
					Err(TypeError::InvalidNumberFormat {
						target: T::type_enum(),
						fragment,
					}
					.into())
				}
			}
			IntErrorKind::PosOverflow => Err(TypeError::NumberOutOfRange {
				target: T::type_enum(),
				fragment,
				descriptor: None,
			}
			.into()),
			IntErrorKind::NegOverflow => Err(TypeError::NumberOutOfRange {
				target: T::type_enum(),
				fragment,
				descriptor: None,
			}
			.into()),
			IntErrorKind::Zero => Err(TypeError::InvalidNumberFormat {
				target: T::type_enum(),
				fragment,
			}
			.into()),
			&_ => unreachable!("{}", err),
		},
	}
}

#[inline]
fn parse_unsigned_generic<T>(fragment: Fragment) -> Result<T, ValueError>
where
	T: FromStr<Err = num::ParseIntError> + TypeInfo + 'static,
{
	let raw_value = fragment.text();

	let needs_trimming = raw_value.as_bytes().first().is_some_and(|&b| b.is_ascii_whitespace())
		|| raw_value.as_bytes().last().is_some_and(|&b| b.is_ascii_whitespace());
	let has_underscores = raw_value.as_bytes().contains(&b'_');

	let value = match (needs_trimming, has_underscores) {
		(false, false) => Cow::Borrowed(raw_value),

		(true, false) => Cow::Borrowed(raw_value.trim()),
		(false, true) => Cow::Owned(raw_value.replace('_', "")),
		(true, true) => Cow::Owned(raw_value.trim().replace('_', "")),
	};

	if value.is_empty() {
		return Err(TypeError::InvalidNumberFormat {
			target: T::type_enum(),
			fragment,
		}
		.into());
	}

	match value.parse::<T>() {
		Ok(v) => Ok(v),
		Err(err) => match err.kind() {
			IntErrorKind::Empty => Err(TypeError::InvalidNumberFormat {
				target: T::type_enum(),
				fragment,
			}
			.into()),
			IntErrorKind::InvalidDigit => {
				if let Ok(f) = value.parse::<f64>() {
					if f < 0.0 {
						return Err(TypeError::NumberOutOfRange {
							target: T::type_enum(),
							fragment,
							descriptor: None,
						}
						.into());
					}
					let truncated = f.trunc();
					let type_enum = T::type_enum();
					let in_range = match type_enum {
						ValueType::Uint8 => truncated >= 0.0 && truncated <= u8::MAX as f64,
						ValueType::Uint16 => truncated >= 0.0 && truncated <= u16::MAX as f64,
						ValueType::Uint32 => truncated >= 0.0 && truncated <= u32::MAX as f64,
						ValueType::Uint64 => truncated >= 0.0 && truncated <= u64::MAX as f64,
						ValueType::Uint128 => truncated >= 0.0 && truncated <= u128::MAX as f64,
						_ => false,
					};
					if in_range {
						Ok(cast_float_to_int::<T>(truncated))
					} else {
						Err(TypeError::NumberOutOfRange {
							target: type_enum,
							fragment,
							descriptor: None,
						}
						.into())
					}
				} else if value.contains("-") {
					Err(TypeError::NumberOutOfRange {
						target: T::type_enum(),
						fragment,
						descriptor: None,
					}
					.into())
				} else {
					Err(TypeError::InvalidNumberFormat {
						target: T::type_enum(),
						fragment,
					}
					.into())
				}
			}
			IntErrorKind::PosOverflow => Err(TypeError::NumberOutOfRange {
				target: T::type_enum(),
				fragment,
				descriptor: None,
			}
			.into()),
			IntErrorKind::NegOverflow => Err(TypeError::NumberOutOfRange {
				target: T::type_enum(),
				fragment,
				descriptor: None,
			}
			.into()),
			IntErrorKind::Zero => Err(TypeError::InvalidNumberFormat {
				target: T::type_enum(),
				fragment,
			}
			.into()),
			&_ => unreachable!("{}", err),
		},
	}
}

#[inline]
fn parse_float_generic<T>(fragment: Fragment) -> Result<T, ValueError>
where
	T: FromStr<Err = num::ParseFloatError> + Copy + TypeInfo + PartialEq + 'static,
{
	let raw_value = fragment.text();

	let needs_trimming = raw_value.as_bytes().first().is_some_and(|&b| b.is_ascii_whitespace())
		|| raw_value.as_bytes().last().is_some_and(|&b| b.is_ascii_whitespace());
	let has_underscores = raw_value.as_bytes().contains(&b'_');

	let value = match (needs_trimming, has_underscores) {
		(false, false) => Cow::Borrowed(raw_value),

		(true, false) => Cow::Borrowed(raw_value.trim()),
		(false, true) => Cow::Owned(raw_value.replace('_', "")),
		(true, true) => Cow::Owned(raw_value.trim().replace('_', "")),
	};

	if value.is_empty() {
		return Err(TypeError::InvalidNumberFormat {
			target: T::type_enum(),
			fragment,
		}
		.into());
	}

	match value.parse::<T>() {
		Ok(v) => {
			if TypeId::of::<T>() == TypeId::of::<f32>() {
				let v_f32 = cast::<f32, T>(v);
				if v_f32.is_infinite() {
					return Err(TypeError::NumberOutOfRange {
						target: T::type_enum(),
						fragment,
						descriptor: None,
					}
					.into());
				}
			} else if TypeId::of::<T>() == TypeId::of::<f64>() {
				let v_f64 = cast::<f64, T>(v);
				if v_f64.is_infinite() {
					return Err(TypeError::NumberOutOfRange {
						target: T::type_enum(),
						fragment,
						descriptor: None,
					}
					.into());
				}
			}
			Ok(v)
		}
		Err(_) => Err(TypeError::InvalidNumberFormat {
			target: T::type_enum(),
			fragment,
		}
		.into()),
	}
}

#[inline]
fn parse_f32(fragment: Fragment) -> Result<f32, ValueError> {
	parse_float_generic::<f32>(fragment)
}

#[inline]
fn parse_f64(fragment: Fragment) -> Result<f64, ValueError> {
	parse_float_generic::<f64>(fragment)
}

#[inline]
fn parse_i8(fragment: Fragment) -> Result<i8, ValueError> {
	parse_signed_generic::<i8>(fragment)
}

#[inline]
fn parse_i16(fragment: Fragment) -> Result<i16, ValueError> {
	parse_signed_generic::<i16>(fragment)
}

#[inline]
fn parse_i32(fragment: Fragment) -> Result<i32, ValueError> {
	parse_signed_generic::<i32>(fragment)
}

#[inline]
fn parse_i64(fragment: Fragment) -> Result<i64, ValueError> {
	parse_signed_generic::<i64>(fragment)
}

#[inline]
fn parse_i128(fragment: Fragment) -> Result<i128, ValueError> {
	parse_signed_generic::<i128>(fragment)
}

#[inline]
fn parse_u8(fragment: Fragment) -> Result<u8, ValueError> {
	parse_unsigned_generic::<u8>(fragment)
}

#[inline]
fn parse_u16(fragment: Fragment) -> Result<u16, ValueError> {
	parse_unsigned_generic::<u16>(fragment)
}

#[inline]
fn parse_u32(fragment: Fragment) -> Result<u32, ValueError> {
	parse_unsigned_generic::<u32>(fragment)
}

#[inline]
fn parse_u64(fragment: Fragment) -> Result<u64, ValueError> {
	parse_unsigned_generic::<u64>(fragment)
}

#[inline]
fn parse_u128(fragment: Fragment) -> Result<u128, ValueError> {
	parse_unsigned_generic::<u128>(fragment)
}

#[cfg(test)]
#[allow(clippy::approx_constant)]
pub mod tests;
