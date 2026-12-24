// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::{
	operator::keyspace::due::{RollingAgeOutKey, TumblingSealSuffix},
	typed::direction::{Asc, Desc},
};
#[cfg(feature = "runtime")]
use reifydb_model::{
	key::operator::{
		keyspace::due::{CustomManagedDueKey, CustomManagedLatest, CustomManagedLatestKey},
		state::{GroupStateKey, group::GroupId},
	},
	state::typed::typed_key,
};
use reifydb_value::util::hash::Hash128;
#[cfg(feature = "runtime")]
use reifydb_value::value::datetime::DateTime;

pub(crate) fn rolling_age_out_key(threshold: u64, owner: Hash128) -> RollingAgeOutKey {
	RollingAgeOutKey {
		threshold: Asc(threshold),
		owner: Desc(owner),
	}
}

pub(crate) fn tumbling_seal_key(threshold: u64, owner: Hash128, window_start: u64) -> TumblingSealSuffix {
	TumblingSealSuffix {
		threshold: Asc(threshold),
		owner: Desc(owner),
		window_start: Desc(window_start),
	}
}

#[cfg(feature = "runtime")]
pub(crate) fn managed_due_key(due: DateTime, group: GroupId) -> CustomManagedDueKey {
	CustomManagedDueKey {
		threshold: Asc(due.to_order()),
		group: Desc(group),
	}
}

#[cfg(feature = "runtime")]
pub(crate) fn managed_latest_key(group: GroupId) -> GroupStateKey {
	typed_key::<CustomManagedLatest>(
		GroupId::ROOT,
		&CustomManagedLatestKey {
			group: Desc(group),
		},
	)
}
