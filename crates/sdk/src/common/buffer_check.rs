// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::error::SdkError;

pub(crate) fn malformed(reason: String) -> SdkError {
	SdkError::InvalidInput(reason)
}
