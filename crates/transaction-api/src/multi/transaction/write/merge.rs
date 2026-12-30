// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_value::error::ValueError;

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Merged {
	Set(EncodedBytes),
	Remove,
	Conflict,
}

pub type Merge = Arc<dyn Fn(Option<&EncodedBytes>) -> Result<Merged, ValueError> + Send + Sync>;
