// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{ArrayRef, PrimitiveArray};
use arrow_schema::FieldRef;
use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::LazyFragment,
	value::{
		column_view::{ColumnView, ViewData},
		container::{decimal_array::decimals, wide_int_array::wides},
		decimal::Decimal,
		is::IsNumber,
		number::safe::convert::SafeConvert,
		value_type::{ValueType, get::GetType},
	},
};

use crate::value::{
	cast::convert::Convert,
	column::{builder::ColumnBuilder, cast::number::fit::convert_family},
};

pub(crate) fn number_to_number(
	data: &ColumnView,
	target: ValueType,
	ctx: impl Convert,
	lazy_fragment: impl LazyFragment,
) -> Result<(FieldRef, ArrayRef), ValueError> {
	if !target.is_number() {
		return Err(TypeError::UnsupportedCast {
			from: data.get_type(),
			to: target,
			fragment: lazy_fragment.fragment(),
		}
		.into());
	}

	macro_rules! cast {
            (
                $src_variant:ident, $src_ty:ty,
                to => [ $( ($dst_variant:ident, $dst_ty:ty) ),* ]
                $(, family => [ $( ($family_variant:ident, $family_ty:ty) ),* ])?
            ) => {
                cast!(
                    $src_variant via PrimitiveArray::values, $src_ty,
                    to => [ $( ($dst_variant, $dst_ty) ),* ]
                    $(, family => [ $( ($family_variant, $family_ty) ),* ])?
                );
            };
            (
                $src_variant:ident via $values:path, $src_ty:ty,
                to => [ $( ($dst_variant:ident, $dst_ty:ty) ),* ]
                $(, family => [ $( ($family_variant:ident, $family_ty:ty) ),* ])?
            ) => {
            if let ViewData::$src_variant(container) = &data.data {
                    let values = $values(container);
                    match target {
                        $(
                        ValueType::$dst_variant => return convert_vec::<$src_ty, $dst_ty>(
                            &values,
                                data.field.name(),
                                ctx,
                                lazy_fragment,
                                ValueType::$dst_variant,
                                ColumnBuilder::push::<$dst_ty>,
                            ),
                        )*
                        $($(
                        ValueType::$family_variant { .. } => return convert_family::<$src_ty, $family_ty>(
                            &values,
                                data.field.name(),
                                ctx,
                                lazy_fragment,
                                target,
                                ColumnBuilder::push::<$family_ty>,
                            ),
                        )*)?
                        _ => {}
                    }
                }
            }
        }

	cast!(Float32, f32,
	    to => [(Float64, f64), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Uint128, u128)],
	    family => [(Decimal, Decimal)]
	);

	cast!(Float64, f64,
	    to => [(Float32, f32), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Uint128, u128)],
	    family => [(Decimal, Decimal)]
	);

	cast!(Int8, i8,
	    to => [(Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128), (Float32, f32), (Float64, f64), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Uint128, u128)],
	    family => [(Decimal, Decimal)]
	);

	cast!(Int16, i16,
	    to => [(Int8, i8), (Int32, i32), (Int64, i64), (Int128, i128), (Float32, f32), (Float64, f64), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Uint128, u128)],
	    family => [(Decimal, Decimal)]
	);

	cast!(Int32, i32,
	    to => [(Int8, i8), (Int16, i16), (Int64, i64), (Int128, i128), (Float32, f32), (Float64, f64), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Uint128, u128)],
	    family => [(Decimal, Decimal)]
	);

	cast!(Int64, i64,
	    to => [(Int8, i8), (Int16, i16), (Int32, i32), (Int128, i128), (Float32, f32), (Float64, f64), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Uint128, u128)],
	    family => [(Decimal, Decimal)]
	);

	cast!(Int128 via wides::<i128>, i128,
	    to => [(Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Float32, f32), (Float64, f64), (Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Uint128, u128)],
	    family => [(Decimal, Decimal)]
	);

	cast!(Uint8, u8,
	    to => [(Uint16, u16), (Uint32, u32), (Uint64, u64), (Uint128, u128), (Float32, f32), (Float64, f64), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128)],
	    family => [(Decimal, Decimal)]
	);

	cast!(Uint16, u16,
	    to => [(Uint8, u8), (Uint32, u32), (Uint64, u64), (Uint128, u128), (Float32, f32), (Float64, f64), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128)],
	    family => [(Decimal, Decimal)]
	);

	cast!(Uint32, u32,
	    to => [(Uint8, u8), (Uint16, u16), (Uint64, u64), (Uint128, u128), (Float32, f32), (Float64, f64), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128)],
	    family => [(Decimal, Decimal)]
	);

	cast!(Uint64, u64,
	    to => [(Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint128, u128), (Float32, f32), (Float64, f64), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128)],
	    family => [(Decimal, Decimal)]
	);

	cast!(Uint128 via wides::<u128>, u128,
	    to => [(Uint8, u8), (Uint16, u16), (Uint32, u32), (Uint64, u64), (Float32, f32), (Float64, f64), (Int8, i8), (Int16, i16), (Int32, i32), (Int64, i64), (Int128, i128)],
	    family => [(Decimal, Decimal)]
	);

	if let ViewData::Decimal(container) = &data.data {
		let container = &decimals(container);
		match target {
			ValueType::Int8 => {
				return convert_vec_clone::<Decimal, i8>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Int8,
					ColumnBuilder::push::<i8>,
				);
			}
			ValueType::Int16 => {
				return convert_vec_clone::<Decimal, i16>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Int16,
					ColumnBuilder::push::<i16>,
				);
			}
			ValueType::Int32 => {
				return convert_vec_clone::<Decimal, i32>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Int32,
					ColumnBuilder::push::<i32>,
				);
			}
			ValueType::Int64 => {
				return convert_vec_clone::<Decimal, i64>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Int64,
					ColumnBuilder::push::<i64>,
				);
			}
			ValueType::Int128 => {
				return convert_vec_clone::<Decimal, i128>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Int128,
					ColumnBuilder::push::<i128>,
				);
			}
			ValueType::Uint8 => {
				return convert_vec_clone::<Decimal, u8>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Uint8,
					ColumnBuilder::push::<u8>,
				);
			}
			ValueType::Uint16 => {
				return convert_vec_clone::<Decimal, u16>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Uint16,
					ColumnBuilder::push::<u16>,
				);
			}
			ValueType::Uint32 => {
				return convert_vec_clone::<Decimal, u32>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Uint32,
					ColumnBuilder::push::<u32>,
				);
			}
			ValueType::Uint64 => {
				return convert_vec_clone::<Decimal, u64>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Uint64,
					ColumnBuilder::push::<u64>,
				);
			}
			ValueType::Uint128 => {
				return convert_vec_clone::<Decimal, u128>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Uint128,
					ColumnBuilder::push::<u128>,
				);
			}
			ValueType::Float32 => {
				return convert_vec_clone::<Decimal, f32>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Float32,
					ColumnBuilder::push::<f32>,
				);
			}
			ValueType::Float64 => {
				return convert_vec_clone::<Decimal, f64>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					ValueType::Float64,
					ColumnBuilder::push::<f64>,
				);
			}
			ValueType::Decimal {
				..
			} => {
				return convert_family::<Decimal, Decimal>(
					container,
					data.field.name(),
					ctx,
					lazy_fragment,
					target,
					ColumnBuilder::push::<Decimal>,
				);
			}
			_ => {}
		}
	}

	let from = data.get_type();
	Err(TypeError::UnsupportedCast {
		from,
		to: target,
		fragment: lazy_fragment.fragment(),
	}
	.into())
}

pub(crate) fn convert_vec<From, To>(
	container: &[From],
	name: &str,
	ctx: impl Convert,
	lazy_fragment: impl LazyFragment,
	target_kind: ValueType,
	mut push: impl FnMut(&mut ColumnBuilder, To),
) -> Result<(FieldRef, ArrayRef), ValueError>
where
	From: Copy + SafeConvert<To> + GetType + IsNumber + Default,
	To: GetType,
{
	let mut out = ColumnBuilder::with_capacity(target_kind, container.len());
	for &val in container {
		match ctx.convert::<From, To>(val, || lazy_fragment.fragment())? {
			Some(v) => push(&mut out, v),
			None => out.push_none(),
		}
	}
	Ok(out.finish(name))
}

pub(crate) fn convert_vec_clone<From, To>(
	container: &[From],
	name: &str,
	ctx: impl Convert,
	lazy_fragment: impl LazyFragment,
	target_kind: ValueType,
	mut push: impl FnMut(&mut ColumnBuilder, To),
) -> Result<(FieldRef, ArrayRef), ValueError>
where
	From: Clone + SafeConvert<To> + GetType + IsNumber + Default,
	To: GetType,
{
	let mut out = ColumnBuilder::with_capacity(target_kind, container.len());
	for val in container {
		let val = val.clone();
		match ctx.convert::<From, To>(val, || lazy_fragment.fragment())? {
			Some(v) => push(&mut out, v),
			None => out.push_none(),
		}
	}
	Ok(out.finish(name))
}
