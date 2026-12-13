// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Debug;

use crate::size_keys::SizeKeys;

pub trait FilterSize: Debug + Send + Sync {
	fn size_keys(&self) -> SizeKeys;

	fn live_keys(&self) -> Option<u64>;
}

#[derive(Debug)]
pub struct StaticFilterSize(SizeKeys);

impl StaticFilterSize {
	pub fn new(keys: SizeKeys) -> Self {
		Self(keys)
	}
}

impl FilterSize for StaticFilterSize {
	fn size_keys(&self) -> SizeKeys {
		self.0
	}

	fn live_keys(&self) -> Option<u64> {
		None
	}
}
