// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_core::{error::diagnostic::catalog::sumtype_variant_not_found, interface::catalog::sumtype::SumType};
use reifydb_value::{error::ValueError, fragment::Fragment, return_error, value::Value};

pub(crate) struct VariantTags<'a> {
	sumtype: &'a SumType,
	resolved: HashMap<Value, u8>,
	tags: Vec<Option<u8>>,
	failure: Option<(usize, ValueError)>,
}

impl<'a> VariantTags<'a> {
	pub(crate) fn new(sumtype: &'a SumType, rows: usize) -> Self {
		Self {
			sumtype,
			resolved: HashMap::new(),
			tags: Vec::with_capacity(rows),
			failure: None,
		}
	}

	pub(crate) fn push(&mut self, value: Value) {
		let row = self.tags.len();
		if self.failure.is_some() {
			self.tags.push(None);
			return;
		}
		let tag = match value {
			Value::None {
				..
			} => Some(0),
			value => match self.resolved.get(&value) {
				Some(&tag) => Some(tag),
				None => match resolve_variant_tag(
					self.sumtype,
					&value,
					Fragment::internal(value.to_string()),
				) {
					Ok(tag) => {
						self.resolved.insert(value, tag);
						Some(tag)
					}
					Err(error) => {
						self.failure = Some((row, error));
						None
					}
				},
			},
		};
		self.tags.push(tag);
	}

	pub(crate) fn finish(self) -> (Vec<Option<u8>>, Option<(usize, ValueError)>) {
		(self.tags, self.failure)
	}
}

pub(crate) fn resolve_variant_tag(sumtype: &SumType, value: &Value, fragment: Fragment) -> Result<u8, ValueError> {
	let tag = match value {
		Value::Utf8(name) => sumtype.variants.iter().find(|v| v.name.eq_ignore_ascii_case(name)).map(|v| v.tag),
		_ => value
			.get_type()
			.is_integer()
			.then(|| value.to_usize())
			.flatten()
			.and_then(|n| u8::try_from(n).ok())
			.filter(|tag| sumtype.variants.iter().any(|v| v.tag == *tag)),
	};
	match tag {
		Some(tag) => Ok(tag),
		None => return_error!(sumtype_variant_not_found(fragment, &sumtype.name)),
	}
}
