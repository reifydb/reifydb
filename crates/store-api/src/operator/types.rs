// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::interface::operator::{OperatorSlice, OperatorStateWrite};
use reifydb_model::{interface::catalog::flow::OperatorId, key::operator::state::GroupStateKey};

#[derive(Debug, Clone)]
pub struct OperatorBatch {
	pub items: Vec<(GroupStateKey, EncodedPodRow)>,
	pub has_more: bool,
}

impl OperatorBatch {
	pub fn empty() -> Self {
		Self {
			items: Vec::new(),
			has_more: false,
		}
	}
}

#[derive(Debug, Clone, PartialEq)]
pub enum BufferedState {
	Row(EncodedPodRow),
	Tombstone,
	Dropped,
	Absent,
}

#[derive(Debug, Clone, PartialEq)]
pub struct BufferedRange {
	pub items: Vec<(GroupStateKey, Option<EncodedPodRow>)>,
	pub dropped: bool,
}

#[derive(Debug, Clone)]
pub enum OperatorWrite {
	Insert {
		operator: OperatorId,
		key: GroupStateKey,
		post: EncodedPodRow,
	},
	Replace {
		operator: OperatorId,
		key: GroupStateKey,
		post: EncodedPodRow,
	},
	Remove {
		operator: OperatorId,
		key: GroupStateKey,
	},
}

impl OperatorWrite {
	pub fn operator(&self) -> OperatorId {
		match self {
			OperatorWrite::Insert {
				operator,
				..
			}
			| OperatorWrite::Replace {
				operator,
				..
			}
			| OperatorWrite::Remove {
				operator,
				..
			} => *operator,
		}
	}

	pub fn key(&self) -> &GroupStateKey {
		match self {
			OperatorWrite::Insert {
				key,
				..
			}
			| OperatorWrite::Replace {
				key,
				..
			}
			| OperatorWrite::Remove {
				key,
				..
			} => key,
		}
	}
}

pub fn classify_slice(slice: &OperatorSlice, existed: &[bool]) -> Vec<OperatorWrite> {
	assert_eq!(
		slice.writes.len(),
		existed.len(),
		"operator slice classification got {} existence answers for {} writes",
		existed.len(),
		slice.writes.len()
	);
	slice.writes
		.iter()
		.zip(existed)
		.map(|((operator, key, write), existed)| match (write, existed) {
			(OperatorStateWrite::Set(post), true) => OperatorWrite::Replace {
				operator: *operator,
				key: key.clone(),
				post: post.clone(),
			},
			(OperatorStateWrite::Set(post), false) => OperatorWrite::Insert {
				operator: *operator,
				key: key.clone(),
				post: post.clone(),
			},
			(OperatorStateWrite::Remove, _) => OperatorWrite::Remove {
				operator: *operator,
				key: key.clone(),
			},
		})
		.collect()
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum StagedWrite {
	Set(EncodedPodRow),
	Remove,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum Scan {
	Forward,
	Backward,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DropMarker {
	OperatorState(OperatorId),
}
