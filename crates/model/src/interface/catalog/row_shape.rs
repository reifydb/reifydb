// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Deref;

use reifydb_codec::row::shape::registered::RegisteredRowShape;

use crate::interface::catalog::storage::StorageId;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OwnedRowShape {
	pub owner: StorageId,
	pub shape: RegisteredRowShape,
}

impl OwnedRowShape {
	pub fn new(owner: StorageId, shape: RegisteredRowShape) -> Self {
		Self {
			owner,
			shape,
		}
	}
}

impl Deref for OwnedRowShape {
	type Target = RegisteredRowShape;

	fn deref(&self) -> &Self::Target {
		&self.shape
	}
}
