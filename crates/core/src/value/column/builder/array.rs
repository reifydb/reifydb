// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use arrow_array::{FixedSizeBinaryArray, builder::FixedSizeBinaryBuilder};
use reifydb_value::error::ValueError;

use crate::internal_error;

pub(crate) fn append_fixed(builder: &mut FixedSizeBinaryBuilder, row: &[u8]) {
	if builder.append_value(row).is_err() {
		panic!(
			"a fixed size builder of {} byte rows can not take a row of {} bytes",
			builder.finish_cloned().value_length(),
			row.len()
		);
	}
}

pub(crate) fn append_fixed_array(
	builder: &mut FixedSizeBinaryBuilder,
	array: &FixedSizeBinaryArray,
) -> Result<(), ValueError> {
	builder.append_array(array).map_err(|e| internal_error!("fixed size append failed: {}", e))
}
