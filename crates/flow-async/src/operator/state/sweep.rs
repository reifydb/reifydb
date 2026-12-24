// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_model::{
	internal_err,
	key::operator::state::{GroupStateKey, group::GroupId, mask::KeyspaceMask},
	state::timer::StateStore,
};
use reifydb_value::error::ValueError;

pub fn sweep_all<S: StateStore + ?Sized>(
	store: &mut S,
	groups: &[GroupId],
	keyspaces: KeyspaceMask,
) -> Result<Vec<(GroupStateKey, EncodedPodRow)>, ValueError> {
	let sweep = store.group_sweep(groups, usize::MAX, keyspaces)?;
	if !sweep.complete {
		return internal_err!("a group sweep stopped before the end of its groups");
	}
	Ok(sweep.rows)
}
