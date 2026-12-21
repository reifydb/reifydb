// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::shape::id::RowShapeId;
use reifydb_core::error::CoreError;
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::{error::IntoDiagnostic, value::value_type::ValueType};

use super::{ROW_SHAPE_KEY, next_row_shape_id};
use crate::store::sequence::generator::u64::encode;

#[test]
fn the_row_shape_sequence_hands_out_the_largest_id() {
	// the last id below the flag bits is still a valid shape id, so stopping one early wastes nothing but is wrong
	let mut txn = create_test_admin_transaction();
	txn.with_single_command([&ROW_SHAPE_KEY.encode()], |tx| {
		tx.set(vec![(ROW_SHAPE_KEY.clone(), encode(RowShapeId::MAX.0 as u64 - 1).into_bytes())])
	})
	.unwrap();

	assert_eq!(next_row_shape_id(&mut *txn).unwrap(), RowShapeId::MAX);
}

#[test]
fn the_row_shape_sequence_stops_at_max() {
	// an id past the mask would be stamped into the flag bits, so DDL must get an error instead
	let mut txn = create_test_admin_transaction();
	txn.with_single_command([&ROW_SHAPE_KEY.encode()], |tx| {
		tx.set(vec![(ROW_SHAPE_KEY.clone(), encode(RowShapeId::MAX.0 as u64).into_bytes())])
	})
	.unwrap();

	let err = next_row_shape_id(&mut *txn).unwrap_err();
	assert_eq!(
		err.diagnostic(),
		CoreError::SequenceExhausted {
			value_type: ValueType::Uint32
		}
		.into_diagnostic()
	);
}
