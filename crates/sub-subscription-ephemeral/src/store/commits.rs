// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub struct Commits(usize);

impl Commits {
	pub const fn new(commits: usize) -> Self {
		Self(commits)
	}

	pub const fn commits(self) -> usize {
		self.0
	}
}
