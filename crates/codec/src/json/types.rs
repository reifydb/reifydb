// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};
use serde_json::Value as JsonValue;

use crate::json::wire_type::WireColumnType;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResponseResultSet {
	#[serde(default, skip_serializing_if = "Option::is_none")]
	pub op: Option<u8>,
	pub columns: Vec<ResponseColumn>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ResponseColumn {
	pub name: String,
	#[serde(rename = "type")]
	pub r#type: WireColumnType,
	pub payload: Vec<JsonValue>,
}
