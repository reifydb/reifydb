// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::error::ValueError;

use crate::error::TransactionError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObjectFilter {
	namespace: String,
	name: String,
}

impl ObjectFilter {
	pub fn parse(spec: &str) -> Result<Self, ValueError> {
		match spec.rsplit_once("::") {
			Some((namespace, name)) if is_full_name(spec) => Ok(Self {
				namespace: namespace.to_string(),
				name: name.to_string(),
			}),
			_ => Err(invalid_name(spec)),
		}
	}

	pub fn matches(&self, namespace: &str, name: &str) -> bool {
		self.namespace == namespace && self.name == name
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NamespaceFilter {
	path: String,
}

impl NamespaceFilter {
	pub fn parse(spec: &str) -> Result<Self, ValueError> {
		if !is_full_name(spec) {
			return Err(invalid_name(spec));
		}
		Ok(Self {
			path: spec.to_string(),
		})
	}

	pub fn matches(&self, path: &str) -> bool {
		self.path == path
	}
}

fn is_full_name(spec: &str) -> bool {
	spec.split("::").all(|part| !part.is_empty() && part.trim() == part && !part.contains(['*', ':']))
}

fn invalid_name(spec: &str) -> ValueError {
	TransactionError::HookNameInvalid {
		name: spec.to_string(),
	}
	.into()
}
