// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_sdk::error::SdkError;
use reifydb_value::error::ValueError;

#[derive(Debug, thiserror::Error)]
pub enum ExtensionError {
	#[error("extern load error: {0}")]
	ExternError(String),

	#[error("extern-WASM load error: {0}")]
	ExternWasmLoad(String),

	#[error("extension invocation failed: {0}")]
	Invocation(String),
}

impl From<ExtensionError> for ValueError {
	fn from(err: ExtensionError) -> Self {
		SdkError::Other(err.to_string()).into()
	}
}
