// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::slice::from_ref;

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{error::CoreError, key::any::TaggedKey};
use reifydb_value::{error::ValueError, value::value_type::ValueType};

use crate::store::sequence::generator::{SequenceTransaction, u64};

impl u64::GeneratorU64 {
	pub(crate) fn next<K: Into<TaggedKey> + Clone>(
		txn: &mut impl SequenceTransaction,
		key: &K,
		default: Option<u64>,
	) -> Result<u64, ValueError> {
		Self::next_batched(txn, key, default, 1)
	}

	pub(crate) fn next_batched<K: Into<TaggedKey> + Clone>(
		txn: &mut impl SequenceTransaction,
		key: &K,
		default: Option<u64>,
		incr: u64,
	) -> Result<u64, ValueError> {
		let encoded = key.clone().into().encode();
		let mut tx = txn.begin_single_command([&encoded])?;
		let result = match tx.get(from_ref(key))?.remove(0) {
			Some(row) => {
				let current_value = u64::decode(EncodedPodRow::view(&row.bytes))?;
				let Some(next_value) =
					current_value.checked_add(incr).filter(|next| *next != current_value)
				else {
					return Err(CoreError::SequenceExhausted {
						value_type: ValueType::Uint64,
					}
					.into());
				};

				tx.set(vec![(key.clone(), u64::encode(next_value).into_bytes())])?;
				next_value
			}
			None => match default {
				Some(value) => {
					tx.set(vec![(key.clone(), u64::encode(value).into_bytes())])?;
					value
				}
				None => {
					let first = 1u64;
					let last = first.saturating_add(incr.saturating_sub(1));

					if first == last && incr > 1 {
						return Err(CoreError::SequenceExhausted {
							value_type: ValueType::Uint64,
						}
						.into());
					}

					tx.set(vec![(key.clone(), u64::encode(last).into_bytes())])?;
					last
				}
			},
		};
		tx.commit()?;
		Ok(result)
	}
}
