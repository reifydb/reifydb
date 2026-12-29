// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_value::value::change_op::ChangeOp;

use crate::{ChangeKind, ResultSetChange};

pub(crate) fn result_sets_to_changes(result_sets: Vec<ResultSet>) -> Vec<ResultSetChange> {
	result_sets
		.into_iter()
		.map(|result_set| ResultSetChange {
			kind: read_op_kind(&result_set),
			result_set,
		})
		.collect()
}

pub(crate) fn read_op_kind(result_set: &ResultSet) -> ChangeKind {
	match result_set.op {
		Some(ChangeOp::Update) => ChangeKind::Update,
		Some(ChangeOp::Remove) => ChangeKind::Remove,
		Some(ChangeOp::Enter) => ChangeKind::Enter,
		Some(ChangeOp::Leave) => ChangeKind::Leave,
		Some(ChangeOp::Insert) | None => ChangeKind::Insert,
	}
}

#[cfg(test)]
mod tests;
