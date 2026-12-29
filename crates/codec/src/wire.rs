// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use serde::{Deserialize, Serialize};

use crate::{
	error::DecodeError,
	result_set::{ResultSet, decode::decode_result_sets},
};

#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum WireFormat {
	#[default]
	Results,
	Rbcf,
}

#[derive(Debug, Clone)]
pub enum RawChangePayload {
	Rbcf(Vec<u8>),
	Empty,
}

impl RawChangePayload {
	pub fn into_result_sets(self) -> Result<Vec<ResultSet>, DecodeError> {
		match self {
			RawChangePayload::Rbcf(bytes) => decode_result_sets(&bytes),
			RawChangePayload::Empty => Ok(Vec::new()),
		}
	}
}
