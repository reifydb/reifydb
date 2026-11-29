// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use syn::{Abi, Attribute, Ident, Meta};

pub(crate) trait Named {
	fn is_named(&self, name: &str) -> bool;
}

pub(crate) trait DocLine {
	fn is_doc(&self) -> bool;
	fn is_plain_attribute(&self) -> bool;
}

pub(crate) trait Convention {
	fn is_c(&self) -> bool;
}

impl Named for Ident {
	fn is_named(&self, name: &str) -> bool {
		self == name
	}
}

impl DocLine for Attribute {
	fn is_doc(&self) -> bool {
		self.path().is_ident("doc") && matches!(self.meta, Meta::NameValue(_))
	}

	fn is_plain_attribute(&self) -> bool {
		!self.is_doc()
	}
}

impl<T> DocLine for &T
where
	T: DocLine,
{
	fn is_doc(&self) -> bool {
		(**self).is_doc()
	}

	fn is_plain_attribute(&self) -> bool {
		(**self).is_plain_attribute()
	}
}

impl Convention for Abi {
	fn is_c(&self) -> bool {
		match &self.name {
			Some(name) => name.value() == "C",
			None => true,
		}
	}
}
