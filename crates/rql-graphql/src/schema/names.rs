// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

use reifydb_model::interface::catalog::id::object::NamespaceId;

#[derive(Debug)]
pub(crate) struct TypeNames {
	fixed: HashSet<String>,
	taken: HashSet<String>,
}

pub(crate) struct Start {
	pub id: NamespaceId,
	pub path: String,
}

impl Start {
	pub(crate) fn below<'a>(&self, path: &'a str) -> Option<&'a str> {
		if self.path.is_empty() {
			return Some(path);
		}
		let rest = path.strip_prefix(self.path.as_str())?;
		match rest.is_empty() {
			true => Some(rest),
			false => rest.strip_prefix("::"),
		}
	}
}

impl TypeNames {
	pub(crate) fn new(fixed: impl Iterator<Item = String>) -> Self {
		let fixed = fixed.collect::<HashSet<_>>();
		Self {
			taken: fixed.clone(),
			fixed,
		}
	}

	pub(crate) fn choose<const N: usize>(
		&self,
		start: &Start,
		path: &str,
		name: &str,
		own: impl Fn(&str) -> [String; N],
	) -> String {
		let short = start.below(path).map(|below| type_name(below, name));
		short.filter(|short| !own(short).iter().any(|own| self.fixed.contains(own)))
			.unwrap_or_else(|| type_name(path, name))
	}

	pub(crate) fn take(&mut self, names: &[String]) -> bool {
		if names.iter().any(|name| self.taken.contains(name)) {
			return false;
		}
		self.taken.extend(names.iter().cloned());
		true
	}

	pub(crate) fn find_taken(&self, names: &[String]) -> Option<String> {
		names.iter().find(|name| self.taken.contains(*name)).cloned()
	}
}

pub(crate) fn field_name(real: &str) -> Option<String> {
	let mut name = real
		.chars()
		.map(|c| {
			if c.is_ascii_alphanumeric() {
				c
			} else {
				'_'
			}
		})
		.collect::<String>();
	if name.starts_with(|c: char| c.is_ascii_digit()) {
		name.insert(0, '_');
	}
	(!name.starts_with("__")).then_some(name)
}

pub(crate) fn enum_value_name(real: &str) -> Option<String> {
	match real {
		"true" | "false" | "null" => Some(format!("_{real}")),
		_ => field_name(real),
	}
}

pub(crate) fn type_name(namespace: &str, object: &str) -> String {
	let mut name = String::new();
	for word in
		namespace.split("::").chain([object]).flat_map(|part| part.split(|c: char| !c.is_ascii_alphanumeric()))
	{
		let mut chars = word.chars();
		if let Some(first) = chars.next() {
			name.push(first.to_ascii_uppercase());
			name.extend(chars);
		}
	}
	if name.is_empty() || name.starts_with(|c: char| c.is_ascii_digit()) {
		name.insert(0, '_');
	}
	name
}
