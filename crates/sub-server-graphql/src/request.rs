// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::HashMap,
	fmt::{self, Formatter},
};

use reifydb_rql_graphql::values::InputValue;
use serde::{
	Deserialize, Deserializer,
	de::{MapAccess, Visitor},
};
use serde_json::{from_str, value::RawValue};
use thiserror::Error;

const LEVELS_MAX: usize = 128;

#[derive(Debug, Clone, PartialEq)]
pub struct GraphqlRequest {
	pub query: String,
	pub operation: Option<String>,
	pub variables: HashMap<String, InputValue>,
}

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum BodyError {
	#[error("the body is not JSON: {0}")]
	NotJson(String),
	#[error("'{parameter}' must be {expected}")]
	Malformed {
		parameter: &'static str,
		expected: &'static str,
	},
}

impl GraphqlRequest {
	pub fn from_body(body: &[u8]) -> Result<Self, BodyError> {
		let not_json = |error: String| BodyError::NotJson(error);
		let text = str::from_utf8(body).map_err(|error| not_json(error.to_string()))?;
		let raw = from_str::<&RawValue>(text).map_err(|error| not_json(error.to_string()))?;
		let mut request = Self {
			query: String::new(),
			operation: None,
			variables: HashMap::new(),
		};
		let mut has_query = false;
		for (name, value) in members(raw).ok_or(malformed("body", "an object"))? {
			match name.as_str() {
				"query" => {
					request.query = text_of(value).ok_or(malformed("query", "a text"))?;
					has_query = true;
				}
				"operationName" if !is_null(value) => {
					let name = text_of(value).ok_or(malformed("operationName", "a text"))?;
					request.operation = Some(name);
				}
				"operationName" => request.operation = None,
				"variables" if !is_null(value) => {
					let variables = members(value).ok_or(malformed("variables", "an object"))?;
					request.variables = variables
						.into_iter()
						.map(|(name, value)| Ok((name, input(value, 1)?)))
						.collect::<Result<_, _>>()?;
				}
				"variables" => request.variables.clear(),
				"extensions" if !is_null(value) => {
					members(value).ok_or(malformed("extensions", "an object"))?;
				}
				_ => {}
			}
		}
		match has_query {
			true => Ok(request),
			false => Err(malformed("query", "a text")),
		}
	}
}

struct Members<'a>(Vec<(String, &'a RawValue)>);

impl<'de> Deserialize<'de> for Members<'de> {
	fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
		struct InOrder;

		impl<'de> Visitor<'de> for InOrder {
			type Value = Members<'de>;

			fn expecting(&self, formatter: &mut Formatter<'_>) -> fmt::Result {
				formatter.write_str("an object")
			}

			fn visit_map<A: MapAccess<'de>>(self, mut map: A) -> Result<Self::Value, A::Error> {
				let mut members = Vec::new();
				while let Some(member) = map.next_entry()? {
					members.push(member);
				}
				Ok(Members(members))
			}
		}

		deserializer.deserialize_map(InOrder)
	}
}

fn malformed(parameter: &'static str, expected: &'static str) -> BodyError {
	BodyError::Malformed {
		parameter,
		expected,
	}
}

pub(crate) fn is_null(raw: &RawValue) -> bool {
	raw.get() == "null"
}

pub(crate) fn text_of(raw: &RawValue) -> Option<String> {
	from_str(raw.get()).ok()
}

pub(crate) fn members(raw: &RawValue) -> Option<Vec<(String, &RawValue)>> {
	from_str::<Members<'_>>(raw.get()).ok().map(|members| members.0)
}

fn input(raw: &RawValue, level: usize) -> Result<InputValue, BodyError> {
	if level > LEVELS_MAX {
		return Err(malformed("variables", "at most 128 levels deep"));
	}
	let text = raw.get();
	let wrong_text = || malformed("variables", "made of valid Unicode texts");
	Ok(match text.as_bytes()[0] {
		b'n' => InputValue::Null,
		b't' => InputValue::Boolean(true),
		b'f' => InputValue::Boolean(false),
		b'"' => InputValue::String(text_of(raw).ok_or_else(wrong_text)?),
		b'[' => {
			let items = from_str::<Vec<&RawValue>>(text).map_err(|_| wrong_text())?;
			InputValue::List(
				items.into_iter().map(|item| input(item, level + 1)).collect::<Result<_, _>>()?,
			)
		}
		b'{' => {
			let members = members(raw).ok_or_else(wrong_text)?;
			let members = members.into_iter().map(|(name, value)| Ok((name, input(value, level + 1)?)));
			InputValue::Object(members.collect::<Result<_, _>>()?)
		}
		_ => InputValue::Number(text.to_string()),
	})
}
