// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	key::{
		operator::{
			keyspace::due::{CustomManagedDueKey, CustomManagedLatest, CustomManagedLatestKey},
			state::{GroupStateKey, group::GroupId},
		},
		typed::direction::{Asc, Desc},
	},
	state::typed::typed_key,
};
use reifydb_value::value::datetime::DateTime;

pub(crate) fn managed_due_key(due: DateTime, group: GroupId) -> CustomManagedDueKey {
	CustomManagedDueKey {
		threshold: Asc(due.to_order()),
		group: Desc(group),
	}
}

pub(crate) fn managed_latest_key(group: GroupId) -> GroupStateKey {
	typed_key::<CustomManagedLatest>(
		GroupId::ROOT,
		&CustomManagedLatestKey {
			group: Desc(group),
		},
	)
}
