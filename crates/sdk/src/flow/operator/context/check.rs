// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	common::OperatorClass,
	key::operator::state::{
		GroupStateKey, KeyspaceId,
		mask::{KeyspaceMask, guest_may_address, is_class_framed_inner},
	},
	state::batch::StateBatch,
};

use crate::error::SdkError;

pub(crate) fn check_emit_count(rows: usize, row_numbers: usize) -> Result<(), SdkError> {
	if rows == row_numbers {
		return Ok(());
	}
	Err(SdkError::InvalidInput(format!("emit of {rows} rows with {row_numbers} row numbers")))
}

pub(crate) fn class_framed(class: OperatorClass, key: &GroupStateKey) -> Result<(), SdkError> {
	if is_class_framed_inner(class, key.as_slice()) {
		return Ok(());
	}
	Err(SdkError::Other(format!(
		"a {class:?} guest state key must name a keyspace its class owns and carry that keyspace's exact suffix width, got {} bytes",
		key.as_slice().len()
	)))
}

pub(crate) fn class_keyspace(class: OperatorClass, keyspace: KeyspaceId) -> Result<(), SdkError> {
	if guest_may_address(class, keyspace) && !keyspace.is_operator_queue() {
		return Ok(());
	}
	Err(SdkError::Other(format!("a {class:?} guest may not read keyspace {}", keyspace.name())))
}

pub(crate) fn guest_sweep_mask(keyspaces: KeyspaceMask) -> KeyspaceMask {
	KeyspaceMask::windowed().intersect(keyspaces)
}

pub(crate) fn check_row_number_keys(keys: &[EncodedKey]) -> Result<(), SdkError> {
	match keys.iter().position(|key| key.is_empty()) {
		Some(slot) => Err(SdkError::Other(format!(
			"a guest row-number batch key at slot {slot} is empty; an empty key names the group row, remove group rows with remove_row_number_for_group"
		))),
		None => Ok(()),
	}
}

pub(crate) fn check_class_batch(class: OperatorClass, batch: &StateBatch) -> Result<(), SdkError> {
	for slot in 0..batch.len() {
		class_framed(class, batch.key(slot))?;
	}
	Ok(())
}
