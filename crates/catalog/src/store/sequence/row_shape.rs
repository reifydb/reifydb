// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_core::{error::CoreError, key::system::SystemSequenceKey};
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
	let id = u32::try_from(next).map_err(|_| CoreError::SequenceExhausted {
		value_type: ValueType::Uint32,
	})?;
	Ok(RowShapeId(id))
}
