// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, hash::Hash};

use crate::change::entry::Change;

pub(crate) trait History<T> {
	fn find_latest<'a, K, F>(&'a self, key_of: F, key: K) -> Option<&'a T>
	where
		F: Fn(&'a T) -> K,
		K: PartialEq;

	fn find_all_latest<'a, K, F, M, G>(&'a self, key_of: F, key: K, member_of: G) -> Vec<&'a T>
	where
		F: Fn(&'a T) -> K,
		K: PartialEq,
		G: Fn(&'a T) -> M,
		M: Eq + Hash;

	fn is_gone<'a, K, F>(&'a self, key_of: F, key: K) -> bool
	where
		T: 'a,
		F: Fn(&'a T) -> K,
		K: PartialEq;
}

impl<T> History<T> for [Change<T>] {
	fn find_latest<'a, K, F>(&'a self, key_of: F, key: K) -> Option<&'a T>
	where
		F: Fn(&'a T) -> K,
		K: PartialEq,
	{
		let change = find_newest_about(self, &key_of, &key)?;
		change.find_kept(&key_of, &key)
	}

	fn find_all_latest<'a, K, F, M, G>(&'a self, key_of: F, key: K, member_of: G) -> Vec<&'a T>
	where
		F: Fn(&'a T) -> K,
		K: PartialEq,
		G: Fn(&'a T) -> M,
		M: Eq + Hash,
	{
		let mut seen = HashSet::new();
		self.iter()
			.rev()
			.filter(|change| change.is_about(&key_of, &key))
			.filter(|change| change.find_state().map(&member_of).is_some_and(|member| seen.insert(member)))
			.filter_map(|change| change.find_kept(&key_of, &key))
			.collect()
	}

	fn is_gone<'a, K, F>(&'a self, key_of: F, key: K) -> bool
	where
		T: 'a,
		F: Fn(&'a T) -> K,
		K: PartialEq,
	{
		find_newest_about(self, &key_of, &key).is_some_and(|change| change.is_departure(&key_of, &key))
	}
}

fn find_newest_about<'a, T, K, F>(changes: &'a [Change<T>], key_of: &F, key: &K) -> Option<&'a Change<T>>
where
	F: Fn(&'a T) -> K,
	K: PartialEq,
{
	changes.iter().rev().find(|change| change.is_about(key_of, key))
}

impl<T> Change<T> {
	fn is_about<'a, K, F>(&'a self, key_of: &F, key: &K) -> bool
	where
		F: Fn(&'a T) -> K,
		K: PartialEq,
	{
		let states = [&self.post, &self.pre];
		states.into_iter().flatten().any(|state| key_of(state).eq(key))
	}

	fn find_state(&self) -> Option<&T> {
		self.post.as_ref().or(self.pre.as_ref())
	}

	fn is_departure<'a, K, F>(&'a self, key_of: &F, key: &K) -> bool
	where
		F: Fn(&'a T) -> K,
		K: PartialEq,
	{
		self.find_kept(key_of, key).is_none()
	}

	fn find_kept<'a, K, F>(&'a self, key_of: &F, key: &K) -> Option<&'a T>
	where
		F: Fn(&'a T) -> K,
		K: PartialEq,
	{
		self.post.as_ref().filter(|post| key_of(post).eq(key))
	}
}

#[cfg(test)]
mod tests;
