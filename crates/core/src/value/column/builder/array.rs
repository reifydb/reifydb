// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{
	Array, ArrowPrimitiveType, FixedSizeBinaryArray, GenericByteArray, PrimitiveArray,
	builder::{FixedSizeBinaryBuilder, GenericByteBuilder, PrimitiveBuilder},
	types::ByteArrayType,
};
use reifydb_value::{error::ValueError, value::container::varlen_array};

use crate::internal_error;

pub(crate) fn primitive_builder<A>(array: PrimitiveArray<A>) -> PrimitiveBuilder<A>
where
	A: ArrowPrimitiveType,
{
	let data_type = array.data_type().clone();
	match array.into_builder() {
		Ok(builder) => builder.with_data_type(data_type),
		Err(array) => {
			let mut builder = PrimitiveBuilder::with_capacity(array.len());
			builder.append_array(&array);
			builder.with_data_type(data_type)
		}
	}
}

pub(crate) fn append_fixed(builder: &mut FixedSizeBinaryBuilder, row: &[u8]) {
	if builder.append_value(row).is_err() {
		panic!(
			"a fixed size builder of {} byte rows can not take a row of {} bytes",
			builder.finish_cloned().value_length(),
			row.len()
		);
	}
}

pub(crate) fn fixed_size_builder(array: &FixedSizeBinaryArray) -> FixedSizeBinaryBuilder {
	let mut builder = FixedSizeBinaryBuilder::with_capacity(array.len(), array.value_length());
	append_fixed_array(&mut builder, array)
		.expect("copying a fixed size array into a builder of its own width failed");
	builder
}

pub(crate) fn append_fixed_array(
	builder: &mut FixedSizeBinaryBuilder,
	array: &FixedSizeBinaryArray,
) -> Result<(), ValueError> {
	builder.append_array(array).map_err(|e| internal_error!("fixed size append failed: {}", e))
}

pub(crate) fn varlen_builder<T>(array: GenericByteArray<T>) -> GenericByteBuilder<T>
where
	T: ByteArrayType<Offset = i64>,
{
	let array = if array.value_offsets()[0] == 0 {
		match array.into_builder() {
			Ok(builder) => return builder,
			Err(array) => array,
		}
	} else {
		array
	};
	let (data, _) = varlen_array::compact_parts(&array);
	let mut builder = GenericByteBuilder::<T>::with_capacity(array.len(), data.len());
	append_varlen(&mut builder, &array)
		.expect("copying a shared or offset utf8 / blob array into a new builder failed");
	builder
}

pub(crate) fn append_varlen<T>(
	builder: &mut GenericByteBuilder<T>,
	array: &GenericByteArray<T>,
) -> Result<(), ValueError>
where
	T: ByteArrayType<Offset = i64>,
{
	builder.append_array(array).map_err(|e| internal_error!("utf8 / blob append failed: {}", e))
}
