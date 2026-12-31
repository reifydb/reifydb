// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_rql_syntax::print::quote_ident;

use crate::describe::error::DescribeFault;

const SEPARATOR: &str = "::";

#[derive(Debug, Clone, PartialEq, Eq, Hash)]
pub(crate) struct ObjectPath {
	namespace: Vec<String>,
	name: String,
}

impl ObjectPath {
	pub(crate) fn below(parent: &ParentNamespace, inner: Option<&str>, name: &str) -> Result<Self, DescribeFault> {
		if !is_name(name) {
			return Err(DescribeFault::WrongSetting {
				setting: "name".to_string(),
				expected: "a name without backticks".to_string(),
			});
		}
		let mut namespace = parent.0.clone();
		if let Some(inner) = inner {
			namespace.extend(segments(inner).ok_or_else(|| DescribeFault::WrongSetting {
				setting: "namespace".to_string(),
				expected: "names joined by ::".to_string(),
			})?);
		}
		Ok(Self {
			namespace,
			name: name.to_string(),
		})
	}

	pub(crate) fn namespace_rql(&self) -> String {
		quoted(&self.namespace)
	}

	pub(crate) fn namespace_plain(&self) -> String {
		self.namespace.join(SEPARATOR)
	}

	pub(crate) fn object_rql(&self) -> String {
		format!("{}{SEPARATOR}{}", self.namespace_rql(), quoted_name(&self.name))
	}

	pub(crate) fn plain(&self) -> String {
		format!("{}{SEPARATOR}{}", self.namespace_plain(), self.name)
	}

	pub(crate) fn plain_below(&self, parent: &ParentNamespace) -> String {
		let inner = self.namespace[parent.0.len()..].iter().chain([&self.name]);
		inner.map(String::as_str).collect::<Vec<_>>().join(SEPARATOR)
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParentNamespace(Vec<String>);

impl ParentNamespace {
	pub(crate) fn parse(text: &str) -> Result<Self, DescribeFault> {
		segments(text).map(Self).ok_or_else(|| DescribeFault::WrongNamespace {
			namespace: text.to_string(),
		})
	}

	pub(crate) fn rql(&self) -> String {
		quoted(&self.0)
	}

	pub(crate) fn plain(&self) -> String {
		self.0.join(SEPARATOR)
	}
}

pub(crate) fn object_name(type_name: &str) -> Result<String, DescribeFault> {
	let is_clear = type_name.starts_with(|c: char| c.is_ascii_uppercase())
		&& !type_name.contains('_')
		&& !type_name.as_bytes().windows(2).any(|pair| pair.iter().all(u8::is_ascii_uppercase));
	if !is_clear {
		return Err(DescribeFault::UnclearName {
			name: type_name.to_string(),
		});
	}
	let mut name = String::new();
	for c in type_name.chars() {
		if c.is_ascii_uppercase() && !name.is_empty() {
			name.push('_');
		}
		name.push(c.to_ascii_lowercase());
	}
	Ok(name)
}

pub(crate) fn quoted_name(name: &str) -> String {
	quote_ident(name).expect("a name with a backtick is refused when it is read").into_owned()
}

fn quoted(names: &[String]) -> String {
	names.iter().map(|name| quoted_name(name)).collect::<Vec<_>>().join(SEPARATOR)
}

fn segments(text: &str) -> Option<Vec<String>> {
	text.split(SEPARATOR).map(|name| is_name(name).then(|| name.to_string())).collect()
}

fn is_name(name: &str) -> bool {
	!name.is_empty() && !name.contains(|c: char| c == '`' || c.is_control())
}
