// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashSet;

#[derive(Debug, Default)]
pub(crate) struct TypeNames {
	taken: HashSet<String>,
}

impl TypeNames {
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
