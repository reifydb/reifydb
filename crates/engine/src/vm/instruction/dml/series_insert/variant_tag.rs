// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_model::{error::diagnostic::catalog::sumtype_variant_not_found, interface::catalog::sumtype::SumType};
use reifydb_value::{error::ValueError, fragment::Fragment, return_error, value::Value};

pub(crate) struct VariantTags<'a> {
	sumtype: &'a SumType,
	resolved: HashMap<Value, u8>,
}

impl<'a> VariantTags<'a> {
	pub(crate) fn new(sumtype: &'a SumType) -> Self {
		Self {
			sumtype,
			resolved: HashMap::new(),
		}
	}

	pub(crate) fn tag(&mut self, value: Value) -> Result<u8, ValueError> {
		if matches!(value, Value::None { .. }) {
			return Ok(0);
		}
		if let Some(&tag) = self.resolved.get(&value) {
			return Ok(tag);
		}
		let name = value.to_string();
		let fragment = Fragment::internal(name);
		let tag = resolve_variant_tag(self.sumtype, &value, fragment)?;
		self.resolved.insert(value, tag);
		Ok(tag)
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
