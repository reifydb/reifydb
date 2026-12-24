// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{key::encoded::EncodedKey, row::layout::RowLayout, tag::ValueKind};
use reifydb_model::{
	common::OperatorClass,
	error::CoreError,
	key::operator::state::{
		GroupStateKey, KeyspaceId,
		mask::{KeyspaceMask, guest_may_address, is_class_framed_inner},
	},
	state::{batch::StateBatch, timer::TimerKind},
};
use reifydb_value::error::ValueError;

use crate::{
	error::SdkError,
	flow::operator::column::{operator::OperatorColumn, sink::emitted_types},
};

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

pub(crate) fn reject_reserved_kind(kind: TimerKind) -> Result<(), SdkError> {
	if kind == TimerKind::ForgetPass {
		return Err(ValueError::from(CoreError::OperatorTimerKindReserved {
			kind: kind.name(),
		})
		.into());
	}
	Ok(())
}

pub(crate) fn reject_unique_rearm(kind: TimerKind) -> Result<(), SdkError> {
	if kind.is_unique() {
		return Err(ValueError::from(CoreError::OperatorTimerKindNotBatched {
			kind: kind.name(),
		})
		.into());
	}
	Ok(())
}

pub(crate) fn check_emitted(
	operator: &str,
	declared: &[OperatorColumn],
	emitted: &[&[(&str, ValueKind, bool)]],
) -> Result<(), SdkError> {
	if declared.is_empty() {
		return Ok(());
	}
	for columns in emitted {
		if columns.len() != declared.len() {
			return Err(SdkError::DeclarationMismatch(format!(
				"{operator} emits {} columns but declares {} output columns",
				columns.len(),
				declared.len()
			)));
		}
		let emitted_types = emitted_types(columns, declared)?;
		for (((name, _, optional), emitted_type), column) in columns.iter().zip(emitted_types).zip(declared) {
			let declared_type = column.type_constraint.get_type();
			if *name != column.name || emitted_type != declared_type {
				return Err(SdkError::DeclarationMismatch(format!(
					"{operator} emits {name} of {emitted_type:?} but declares {} of {declared_type:?}",
					column.name
				)));
			}
			let declared_optional = column.type_constraint.is_optional();
			if *optional != declared_optional {
				return Err(SdkError::DeclarationMismatch(format!(
					"{operator} emits {name} with optional {optional} but declares {} with optional {declared_optional}",
					column.name
				)));
			}
		}
	}
	Ok(())
}

pub(crate) fn check_inputs(operator: &str, declared: &[OperatorColumn], layout: &RowLayout) -> Result<(), SdkError> {
	for column in declared {
		let declared_optional = column.type_constraint.is_optional();
		let arrives_optional = layout
			.columns()
			.iter()
			.any(|arriving| arriving.name == column.name && arriving.field_type.optional);
		if arrives_optional && !declared_optional {
			return Err(SdkError::DeclarationMismatch(format!(
				"{operator} receives {} with optional true but declares {} with optional false",
				column.name, column.name
			)));
		}
	}
	Ok(())
}
