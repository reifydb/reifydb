// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_model::{error::CoreError, key::system::SystemSequenceKey};
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::{
	store::sequence::generator::{SequenceTransaction, u64::GeneratorU64},
	system::ids::sequences::ROW_SHAPE,
};

const ROW_SHAPE_KEY: SystemSequenceKey = SystemSequenceKey {
	sequence: ROW_SHAPE,
};

pub(crate) fn next_row_shape_id(txn: &mut impl SequenceTransaction) -> Result<RowShapeId, ValueError> {
	let next = GeneratorU64::next(txn, &ROW_SHAPE_KEY, None)?;
	if next > RowShapeId::MAX.0 as u64 {
		return Err(CoreError::SequenceExhausted {
			value_type: ValueType::Uint32,
		}
		.into());
	}
	Ok(RowShapeId(next as u32))
}

#[cfg(test)]
mod tests;
