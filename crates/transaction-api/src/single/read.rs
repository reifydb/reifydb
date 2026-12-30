// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::store::SingleVersionRow;
use reifydb_runtime::sync::rwlock::{ArcRwLock, OwnedRwLockReadGuard};
use reifydb_value::{error::ValueError, util::hex::encode};

use super::*;
use crate::error::TransactionError;

pub struct KeyReadLock {
	_guard: OwnedRwLockReadGuard<()>,
}

impl KeyReadLock {
	pub(crate) fn new(lock: ArcRwLock<()>) -> Self {
		Self {
			_guard: lock.read(),
		}
	}
}

pub struct SingleReadTransaction<'a> {
	pub(crate) inner: &'a dyn SingleTransactionApi,
	pub(crate) ctx: Arc<TransactionContext>,
	pub(crate) keys: Vec<EncodedKey>,
	pub(crate) _key_locks: Vec<KeyReadLock>,
}

impl<'a> SingleReadTransaction<'a> {
	#[inline]
	fn check_key_allowed(&self, key: &EncodedKey) -> Result<(), ValueError> {
		if self.keys.iter().any(|k| k == key) {
			Ok(())
		} else {
			Err(TransactionError::KeyOutOfScope {
				key: encode(key),
			}
			.into())
		}
	}

	pub fn get(&mut self, keys: &[EncodedKey]) -> Result<Vec<Option<SingleVersionRow>>, ValueError> {
		for key in keys {
			self.check_key_allowed(key)?;
		}
		if keys.is_empty() {
			return Ok(Vec::new());
		}
		self.inner.get(&self.ctx, keys)
	}
}
