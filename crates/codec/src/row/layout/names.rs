// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

const SCANNED_MAX: usize = 32;

pub(crate) fn is_sorted(count: usize) -> bool {
	count > SCANNED_MAX
}

pub(crate) fn sort_by_name<'a>(count: usize, name_at: impl Fn(usize) -> &'a str) -> Box<[u32]> {
	let mut sorted: Vec<u32> = (0..count as u32).collect();
	sorted.sort_by_key(|index| name_at(*index as usize));
	sorted.into()
}

pub(crate) fn named<'s, 'a>(sorted: &'s [u32], name_at: impl Fn(usize) -> &'a str, name: &str) -> &'s [u32] {
	let start = sorted.partition_point(|index| name_at(*index as usize) < name);
	let count = sorted[start..].iter().take_while(|index| name_at(**index as usize) == name).count();
	&sorted[start..start + count]
}

pub struct NameLookup<'a> {
	names: Vec<&'a str>,
	sorted: Option<Box<[u32]>>,
}

impl<'a> NameLookup<'a> {
	pub fn new(names: impl IntoIterator<Item = &'a str>) -> Self {
		let names: Vec<&str> = names.into_iter().collect();
		let sorted = is_sorted(names.len()).then(|| sort_by_name(names.len(), |index| names[index]));
		Self {
			names,
			sorted,
		}
	}

	pub fn contains(&self, name: &str) -> bool {
		self.first(name).is_some()
	}

	pub fn first(&self, name: &str) -> Option<usize> {
		match &self.sorted {
			Some(sorted) => {
				named(sorted, |index| self.names[index], name).first().map(|index| *index as usize)
			}
			None => self.names.iter().position(|found| *found == name),
		}
	}

	pub fn last(&self, name: &str) -> Option<usize> {
		match &self.sorted {
			Some(sorted) => {
				named(sorted, |index| self.names[index], name).last().map(|index| *index as usize)
			}
			None => self.names.iter().rposition(|found| *found == name),
		}
	}
}
