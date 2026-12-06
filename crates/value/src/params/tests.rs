// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::*;
use crate::{params::Params, value::into::IntoValue};

#[test]
fn test_params_macro_ordinal() {
	let params = params![42, true, "hello"];
	match params {
		Params::Ordinal(values) => {
			assert_eq!(values.len(), 3);
			assert_eq!(values[0], Value::Int4(42));
			assert_eq!(values[1], Value::Boolean(true));
			assert_eq!(values[2], Value::Utf8("hello".to_string()));
		}
		_ => panic!("Expected ordinal params"),
	}
}

#[test]
fn test_params_macro_named() {
	let params = params! {
	    name: true,
	    other: 42,
	    message: "test"
	};
	match params {
		Params::Named(map) => {
			assert_eq!(map.len(), 3);
			assert_eq!(map.get("name"), Some(&Value::Boolean(true)));
			assert_eq!(map.get("other"), Some(&Value::Int4(42)));
			assert_eq!(map.get("message"), Some(&Value::Utf8("test".to_string())));
		}
		_ => panic!("Expected named params"),
	}
}

#[test]
fn test_params_macro_named_with_strings() {
	let params = params! {
	    "string_key": 100,
	    ident_key: 200,
	    "another-key": "value"
	};
	match params {
		Params::Named(map) => {
			assert_eq!(map.len(), 3);
			assert_eq!(map.get("string_key"), Some(&Value::Int4(100)));
			assert_eq!(map.get("ident_key"), Some(&Value::Int4(200)));
			assert_eq!(map.get("another-key"), Some(&Value::Utf8("value".to_string())));
		}
		_ => panic!("Expected named params"),
	}
}

#[test]
fn test_params_macro_empty() {
	let params = params!();
	assert_eq!(params, Params::None);

	let params2 = params! {};
	assert_eq!(params2, Params::None);

	let params3 = params![];
	assert_eq!(params3, Params::None);
}

#[test]
fn test_params_macro_with_values() {
	let v1 = Value::Int64(100);
	let v2 = 200i64.into_value();

	let params = params![v1, v2, 300];
	match params {
		Params::Ordinal(values) => {
			assert_eq!(values.len(), 3);
			assert_eq!(values[0], Value::Int64(100));
			assert_eq!(values[1], Value::Int64(200));
			assert_eq!(values[2], Value::Int4(300));
		}
		_ => panic!("Expected ordinal params"),
	}
}

#[test]
fn test_params_macro_trailing_comma() {
	let params1 = params![1, 2, 3,];
	let params2 = params! { a: 1, b: 2};

	match params1 {
		Params::Ordinal(values) => {
			assert_eq!(values.len(), 3)
		}
		_ => panic!("Expected ordinal params"),
	}

	match params2 {
		Params::Named(map) => assert_eq!(map.len(), 2),
		_ => panic!("Expected named params"),
	}
}
