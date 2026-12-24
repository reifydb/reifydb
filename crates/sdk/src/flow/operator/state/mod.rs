// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::{
	operator::state::{OperatorState, decode},
	pod::EncodedPodRow,
};
use reifydb_value::error::ValueError;

use crate::error::SdkError;

#[inline]
pub fn encode_payload<T: OperatorState>(value: &T) -> Result<EncodedPodRow, SdkError> {
	Ok(value.encode_state().map_err(ValueError::from)?)
}

#[inline]
pub fn decode_payload<T: OperatorState>(row: &EncodedPodRow) -> Result<T, SdkError> {
	Ok(decode(row).map_err(ValueError::from)?)
}
