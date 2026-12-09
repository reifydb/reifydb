// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{
	error::{TypeError, ValueError},
	fragment::{Fragment, LazyFragment},
	value::{Value, blob::Blob, value_type::ValueType},
};

pub(crate) fn value_to_blob(value: &Value, lazy_fragment: &impl LazyFragment) -> Result<Value, ValueError> {
	match value {
		Value::Utf8(text) => Ok(Value::Blob(text_to_blob(text))),
		_ => Err(TypeError::UnsupportedCast {
			from: value.get_type(),
			to: ValueType::Blob,
			fragment: lazy_fragment.fragment(),
		}
		.into()),
	}
}

pub(crate) fn text_to_blob(text: &str) -> Blob {
	Blob::from_utf8(Fragment::internal(text))
}
