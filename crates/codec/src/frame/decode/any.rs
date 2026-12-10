// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::{Value, value_type::ValueType};

use super::Cells;
use crate::{error::DecodeError, reader::Reader, value::decode_value_from};

pub(crate) fn decode_any_column(row_count: usize, data: &[u8], defined: Option<&[bool]>) -> Result<Cells, DecodeError> {
	let mut r = Reader::new(data);
	let mut values = Vec::with_capacity(row_count);
	for row in 0..row_count {
		match decode_value_from(&mut r)? {
			Value::None {
				..
			} if defined.is_some_and(|defined| defined[row]) => {
				return Err(DecodeError::InvalidData(format!(
					"any cell at row {row} holds a none under a set valid bit"
				)));
			}
			Value::None {
				inner: ValueType::Any,
			} => values.push(None),
			value => values.push(Some(value)),
		}
	}
	Ok(values)
}
