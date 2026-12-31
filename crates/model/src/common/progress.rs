// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

use crate::common::CommitVersion;

#[derive(Debug, Copy, Clone, PartialEq, Eq, Hash)]
pub enum CommitDurability {
	Committed,
	Written,
	Durable,
}

#[repr(transparent)]
#[derive(Debug, Default, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct WrittenVersion(pub u64);

#[repr(transparent)]
#[derive(Debug, Default, Copy, Clone, PartialOrd, PartialEq, Ord, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct DurableVersion(pub u64);

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub struct CommitProgress {
	pub committed: CommitVersion,
	pub written: WrittenVersion,
	pub durable: DurableVersion,
}

impl CommitProgress {
	pub fn at(&self, durability: CommitDurability) -> CommitVersion {
		match durability {
			CommitDurability::Committed => self.committed,
			CommitDurability::Written => CommitVersion(self.written.0),
			CommitDurability::Durable => CommitVersion(self.durable.0),
		}
	}

	pub fn durability_of(&self, version: CommitVersion) -> Option<CommitDurability> {
		[CommitDurability::Durable, CommitDurability::Written, CommitDurability::Committed]
			.into_iter()
			.find(|durability| version <= self.at(*durability))
	}
}
