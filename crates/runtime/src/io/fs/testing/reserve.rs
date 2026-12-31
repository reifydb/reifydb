// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::TestingFileMut;
use crate::io::fs::{FsError, Reserve};

impl Reserve for TestingFileMut {
	fn reserve(&self, len: u64) -> Result<(), FsError> {
		self.fs.syscall();
		self.fs.hooks.on_reserve(self.id, len);
		self.inner.reserve(len)
	}
}
