// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg_attr(not(debug_assertions), deny(clippy::disallowed_methods))]
#![cfg_attr(debug_assertions, warn(clippy::disallowed_methods))]
#![cfg_attr(not(debug_assertions), deny(warnings))]
#![allow(clippy::tabs_in_doc_comments)]

#[cfg(all(test, reifydb_test_dylib))]
extern crate reifydb_test_dylib;

pub mod config;
pub mod entry;
pub mod memory;
pub mod rows;
pub mod storage;
pub mod store;
#[cfg(feature = "testing")]
pub mod testing;

use std::collections::HashMap;

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_core::interface::store::EntryKind;
use reifydb_model::{
	common::CommitVersion,
	interface::store::cursor::{Cursor, ScannedStop},
	key::typed::OpaqueKey,
};
use reifydb_value::util::cowvec::CowVec;

#[derive(Debug, Copy, Clone, PartialEq, Eq)]
pub enum MultiVersionScope {
	AsOf {
		read: CommitVersion,
	},
	Between {
		after: CommitVersion,
		read: CommitVersion,
	},
}

impl MultiVersionScope {
	#[inline]
	pub fn read(&self) -> CommitVersion {
		match self {
			MultiVersionScope::AsOf {
				read,
			}
			| MultiVersionScope::Between {
				read,
				..
			} => *read,
		}
	}

	#[inline]
	pub fn contains(&self, v: CommitVersion) -> bool {
		match self {
			MultiVersionScope::AsOf {
				read,
			} => v <= *read,
			MultiVersionScope::Between {
				after,
				read,
			} => v > *after && v <= *read,
		}
	}
}

pub type TierBatch = HashMap<EntryKind, Vec<(EncodedKey, Option<CowVec<u8>>)>>;

#[derive(Debug, Clone)]
pub enum VersionedGetResult {
	Value {
		value: CowVec<u8>,
		version: CommitVersion,
	},
	Tombstone,
	NotFound,
}

impl VersionedGetResult {
	pub fn value(self) -> Option<CowVec<u8>> {
		match self {
			VersionedGetResult::Value {
				value,
				..
			} => Some(value),
			VersionedGetResult::Tombstone | VersionedGetResult::NotFound => None,
		}
	}
}

#[derive(Debug, Clone)]
pub struct RawEntry<K = EncodedKey> {
	pub key: K,
	pub version: CommitVersion,
	pub value: Option<CowVec<u8>>,
}

#[derive(Debug, Clone)]
pub struct RangeBatch<K = EncodedKey> {
	pub entries: Vec<RawEntry<K>>,
	pub has_more: bool,
}

impl<K> RangeBatch<K> {
	pub fn empty() -> Self {
		Self {
			entries: Vec::new(),
			has_more: false,
		}
	}

	pub fn is_empty(&self) -> bool {
		self.entries.is_empty()
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RangeStop {
	Scanned,
	AbsentTable,
}

pub type RangeCursor = Cursor<RangeStop, OpaqueKey>;

impl ScannedStop for RangeStop {
	fn scanned(&self) -> bool {
		matches!(self, RangeStop::Scanned)
	}
}
