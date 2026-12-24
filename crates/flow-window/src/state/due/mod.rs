// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::{
	operator::keyspace::due::{RollingAgeOutKey, TumblingSealSuffix},
	typed::direction::{Asc, Desc},
};
use reifydb_value::util::hash::Hash128;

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
