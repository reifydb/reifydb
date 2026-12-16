// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_profiler::category::{CategorySet, ProfilerCategory, ProfilerLevel};

pub struct ProfilerConfigurator {
	pub categories: CategorySet,
	pub accumulator_capacity: usize,
	pub scope_local_capacity: usize,
}

impl Default for ProfilerConfigurator {
	fn default() -> Self {
		Self::new()
	}
}

impl ProfilerConfigurator {
	pub fn new() -> Self {
		Self {
			categories: CategorySet::all_at(ProfilerLevel::Debug),
			accumulator_capacity: 4096,
			scope_local_capacity: 256,
		}
	}

	pub fn with_category_level(mut self, c: ProfilerCategory, level: ProfilerLevel) -> Self {
		self.categories.insert_at(c, level);
		self
	}

	pub fn with_categories(mut self, cs: impl IntoIterator<Item = ProfilerCategory>) -> Self {
		let mut set = CategorySet::empty();
		for c in cs {
			set.insert(c);
		}
		self.categories = set;
		self
	}

	pub fn with_categories_levels(
		mut self,
		cs: impl IntoIterator<Item = (ProfilerCategory, ProfilerLevel)>,
	) -> Self {
		let mut set = CategorySet::empty();
		for (c, level) in cs {
			set.insert_at(c, level);
		}
		self.categories = set;
		self
	}
}

#[cfg(test)]
mod tests;
