// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::{error::CoreError, interface::catalog::id::buffer::QueueId, key::queue::QueueDeduplicationKey};
use reifydb_test_harness::engine::create_test_admin_transaction;
use reifydb_value::{error::IntoDiagnostic, value::value_type::ValueType};

use super::u64::{GeneratorU64, decode, encode};

fn seq_key(name: &str) -> QueueDeduplicationKey {
	QueueDeduplicationKey::new(QueueId(1), name.as_bytes().iter().map(|b| !b).collect::<Vec<u8>>())
}

#[test]
fn test_ok() {
	let mut txn = create_test_admin_transaction();
	let iterations = 999u32.min((u64::MAX as u128).saturating_sub(1u64 as u128) as u32);
	let count = (1u64 as u128).saturating_add(iterations as u128) as u64;
	for expected in 1u64..count {
		let got = GeneratorU64::next(&mut *txn, &seq_key("sequence"), None).unwrap();
		assert_eq!(got, expected);
	}

	let key = seq_key("sequence");
	let encoded = key.encode();
	let mut tx = txn.begin_single_query([&encoded]).unwrap();
	let single = tx.get(from_ref(&encoded)).unwrap().remove(0).unwrap();
	let final_val = (1u64 as u128).saturating_add((iterations.saturating_sub(1)) as u128) as u64;
	assert_eq!(decode(EncodedPodRow::view(&single.bytes)).unwrap(), final_val);
}

#[test]
fn test_exhaustion() {
	let mut txn = create_test_admin_transaction();

	let key = seq_key("sequence");
	txn.with_single_command([&key.encode()], |tx| tx.set(vec![(key.clone(), encode(u64::MAX).into_bytes())]))
		.unwrap();

	let err = GeneratorU64::next(&mut *txn, &seq_key("sequence"), None).unwrap_err();
	assert_eq!(
		err.diagnostic(),
		CoreError::SequenceExhausted {
			value_type: ValueType::Uint64
		}
		.into_diagnostic()
	);
}

#[test]
fn testault() {
	let mut txn = create_test_admin_transaction();

	let val_default = (1u64 as u32).saturating_add(99).min(u64::MAX as u32) as u64;
	let got = GeneratorU64::next(&mut *txn, &seq_key("sequence_with_default"), Some(val_default)).unwrap();
	assert_eq!(got, val_default);

	let next_default = (1u64 as u32).saturating_add(998).min(u64::MAX as u32) as u64;
	let got = GeneratorU64::next(&mut *txn, &seq_key("sequence_with_default"), Some(next_default)).unwrap();
	assert_eq!(got, (val_default as u32).saturating_add(1).min(u64::MAX as u32) as u64);
}

#[test]
fn test_batched_ok() {
	let mut txn = create_test_admin_transaction();

	let type_range = (u64::MAX as u128).saturating_sub(1u64 as u128);
	let (batch_size_1, iterations_1, batch_size_2, iterations_2) = if type_range < 200_000 {
		let bs1 = (5u32.min(type_range as u32 / 40)) as u64;
		let bs2 = (10u32.min(type_range as u32 / 20)) as u64;
		(
			bs1,
			20u32.min((type_range / (bs1 as u128)) as u32),
			bs2,
			10u32.min((type_range / (bs2 as u128)) as u32),
		)
	} else {
		let bs1 = 5000u32 as u64;
		let bs2 = 10000u32 as u64;
		(bs1, 20, bs2, 10)
	};

	for i in 0..iterations_1 {
		let expected = (1u64 as u128)
			.saturating_add((batch_size_1 as u128) * ((i as u128) + 1))
			.saturating_sub(1) as u64;
		let got = GeneratorU64::next_batched(&mut *txn, &seq_key("sequence_by_5000"), None, batch_size_1)
			.unwrap();
		assert_eq!(got, expected, "Call {} should return {}", i + 1, expected);
	}

	let key = seq_key("sequence_by_5000");
	let encoded = key.encode();
	let mut tx = txn.begin_single_query([&encoded]).unwrap();
	let single = tx.get(from_ref(&encoded)).unwrap().remove(0).unwrap();
	let final_val =
		(1u64 as u128).saturating_add((batch_size_1 as u128) * (iterations_1 as u128)).saturating_sub(1) as u64;
	assert_eq!(decode(EncodedPodRow::view(&single.bytes)).unwrap(), final_val);

	for i in 0..iterations_2 {
		let expected = (1u64 as u128)
			.saturating_add((batch_size_2 as u128) * ((i as u128) + 1))
			.saturating_sub(1) as u64;
		let got = GeneratorU64::next_batched(&mut *txn, &seq_key("sequence_by_10000"), None, batch_size_2)
			.unwrap();
		assert_eq!(got, expected, "Call {} should return {}", i + 1, expected);
	}
}

#[test]
fn test_batched_exhaustion() {
	let mut txn = create_test_admin_transaction();

	let batch_size_val = 5000u32.min(((u64::MAX as u128).saturating_sub(1u64 as u128) / 2) as u32);
	let batch_size = batch_size_val as u64;
	let initial_val = ((u64::MAX as u128).saturating_sub((batch_size_val * 2) as u128)) as u64;

	let key = seq_key("sequence");
	txn.with_single_command([&key.encode()], |tx| tx.set(vec![(key.clone(), encode(initial_val).into_bytes())]))
		.unwrap();

	let result = GeneratorU64::next_batched(&mut *txn, &seq_key("sequence"), None, batch_size).unwrap();

	assert!(result > initial_val);

	loop {
		match GeneratorU64::next_batched(&mut *txn, &seq_key("sequence"), None, batch_size) {
			Ok(val) => {
				if val == u64::MAX {
					break;
				}
			}
			Err(_) => break,
		}
	}

	let err = GeneratorU64::next_batched(&mut *txn, &seq_key("sequence"), None, batch_size).unwrap_err();
	assert_eq!(
		err.diagnostic(),
		CoreError::SequenceExhausted {
			value_type: ValueType::Uint64
		}
		.into_diagnostic()
	);
}

#[test]
fn a_batch_past_the_end_takes_nothing_and_leaves_the_tail_to_a_batch_that_fits() {
	let mut txn = create_test_admin_transaction();
	let key = seq_key("tail");
	txn.with_single_command([&key.encode()], |tx| tx.set(vec![(key.clone(), encode(u64::MAX - 2).into_bytes())]))
		.unwrap();

	let err = GeneratorU64::next_batched(&mut *txn, &key, None, 5).unwrap_err();
	assert_eq!(
		err.diagnostic(),
		CoreError::SequenceExhausted {
			value_type: ValueType::Uint64
		}
		.into_diagnostic()
	);
	assert_eq!(GeneratorU64::next_batched(&mut *txn, &key, None, 2).unwrap(), u64::MAX);
}

#[test]
fn test_batched_default() {
	let mut txn = create_test_admin_transaction();

	let type_range = (u64::MAX as u128).saturating_sub(1u64 as u128);
	let val_default = (1u64 as u128).saturating_add(99.min(type_range / 4)) as u64;
	let batch_size = (5000u32.min((type_range / 4) as u32)) as u64;
	let got =
		GeneratorU64::next_batched(&mut *txn, &seq_key("sequence_with_default"), Some(val_default), batch_size)
			.unwrap();
	assert_eq!(got, val_default);

	let next_default = (1u64 as u128).saturating_add(998.min(type_range / 3)) as u64;
	let got = GeneratorU64::next_batched(
		&mut *txn,
		&seq_key("sequence_with_default"),
		Some(next_default),
		batch_size,
	)
	.unwrap();
	assert_eq!(got, (val_default as u128).saturating_add(batch_size as u128).min(u64::MAX as u128) as u64);
}
