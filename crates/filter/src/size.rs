// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use crate::size_keys::SizeKeys;

pub trait FilterSize: Debug + Send + Sync {
	fn size_keys(&self) -> SizeKeys;

	fn live_keys(&self) -> Option<u64>;
}
