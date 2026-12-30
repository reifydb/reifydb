// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Range;

use crate::fragment::Fragment;

pub struct SourceMap {
	spans: Vec<(Range<u32>, Fragment)>,
}

impl SourceMap {
	pub fn new(spans: Vec<(Range<u32>, Fragment)>) -> Self {
		Self {
			spans,
		}
	}

	pub fn find(&self, range: &Range<u32>) -> Option<&Fragment> {
		self.spans
			.iter()
			.filter(|(span, fragment)| {
				span.start <= range.start && range.end <= span.end && is_user(fragment)
			})
			.min_by_key(|(span, _)| span.end - span.start)
			.map(|(_, fragment)| fragment)
	}

	pub fn inside(&self, range: &Range<u32>) -> Option<Fragment> {
		let within: Vec<Fragment> = self
			.spans
			.iter()
			.filter(|(span, fragment)| {
				range.start <= span.start && span.end <= range.end && is_user(fragment)
			})
			.map(|(_, fragment)| fragment.clone())
			.collect();
		if within.is_empty() {
			return None;
		}
		Some(Fragment::merge_all(within))
	}

	pub fn fragments(&self) -> impl Iterator<Item = &Fragment> {
		self.spans.iter().map(|(_, fragment)| fragment)
	}

	pub fn first_user(&self) -> Option<&Fragment> {
		self.spans.iter().map(|(_, fragment)| fragment).find(|fragment| is_user(fragment))
	}
}

fn is_user(fragment: &Fragment) -> bool {
	matches!(fragment, Fragment::Statement { .. } | Fragment::Derived { .. })
}
