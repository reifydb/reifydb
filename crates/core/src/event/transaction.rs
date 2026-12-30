// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{common::ChangeVersion, delta::Delta};
use reifydb_value::{util::cowvec::CowVec, value::datetime::DateTime};

use crate::wal::{CommitLayer, lsn::Lsn};

define_event! {
	pub struct PostCommitEvent {
		pub deltas: CowVec<Delta>,
		pub version: ChangeVersion,
		pub lsn: Lsn,
		pub at: DateTime,
		pub layers: CowVec<CommitLayer>,
	}
}
