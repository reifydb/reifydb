// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_value::fragment::Fragment;

use super::catalog::namespace::Namespace;
pub mod buffer;
pub mod column;
pub mod meta;
pub mod object;
pub mod table;
pub mod view;

#[derive(Debug, Clone, PartialEq)]
pub enum ResolvedNamespace {
	Local(Arc<ResolvedNamespaceInner>),
	Remote(Arc<ResolvedNamespaceInner>),
}

#[derive(Debug, PartialEq)]
pub struct ResolvedNamespaceInner {
	identifier: Fragment,
	def: Namespace,
}

impl ResolvedNamespace {
	pub fn new(identifier: Fragment, def: Namespace) -> Self {
		let is_remote = def.is_remote();
		let inner = Arc::new(ResolvedNamespaceInner {
			identifier,
			def,
		});
		if is_remote {
			ResolvedNamespace::Remote(inner)
		} else {
			ResolvedNamespace::Local(inner)
		}
	}

	fn inner(&self) -> &ResolvedNamespaceInner {
		match self {
			ResolvedNamespace::Local(inner) | ResolvedNamespace::Remote(inner) => inner,
		}
	}

	pub fn name(&self) -> &str {
		self.inner().def.name()
	}

	pub fn def(&self) -> &Namespace {
		&self.inner().def
	}

	pub fn fragment(&self) -> &Fragment {
		&self.inner().identifier
	}

	pub fn is_remote(&self) -> bool {
		matches!(self, Self::Remote(_))
	}

	pub fn address(&self) -> Option<&str> {
		self.inner().def.address()
	}

	pub fn to_static(&self) -> ResolvedNamespace {
		let inner = self.inner();
		ResolvedNamespace::new(Fragment::internal(inner.identifier.text()), inner.def.clone())
	}
}

#[cfg(test)]
pub mod tests;
