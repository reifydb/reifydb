// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod key;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub mod size;
#[cfg(all(feature = "sqlite", not(target_arch = "wasm32")))]
pub mod source;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::EntryKind;
use reifydb_model::{default, util::bloom::hash_item};

use crate::filter::key::FilterDomain;

pub const FILTER_KEYS_MIN: u64 = if default::TESTING {
	default::store::MULTI_FILTER_KEYS_MIN_TESTING
} else {
	default::store::MULTI_FILTER_KEYS_MIN
};

pub struct MultiKeys;

impl FilterDomain for MultiKeys {
	type Key<'a> = (EntryKind, &'a EncodedKey);

	fn hash(key: Self::Key<'_>) -> u64 {
		hash_item(&(key.0, key.1.as_slice()))
	}
}
