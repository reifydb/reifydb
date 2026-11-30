// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	alloc::Layout,
	ptr::{copy_nonoverlapping, null_mut},
};

use bumpalo::Bump;

pub struct Arena {
	bump: Bump,
}

impl Default for Arena {
	fn default() -> Self {
		Self::new()
	}
}

impl Arena {
	pub fn new() -> Self {
		Self {
			bump: Bump::new(),
		}
	}

	pub fn alloc(&self, size: usize) -> *mut u8 {
		self.alloc_aligned(size, 8)
	}

	pub fn alloc_aligned(&self, size: usize, align: usize) -> *mut u8 {
		if size == 0 {
			return null_mut();
		}
		let layout = Layout::from_size_align(size, align).unwrap();
		self.bump.alloc_layout(layout).as_ptr()
	}

	pub fn copy_bytes(&self, bytes: &[u8]) -> *mut u8 {
		if bytes.is_empty() {
			return null_mut();
		}
		let ptr = self.alloc(bytes.len());
		if !ptr.is_null() {
			// SAFETY: alloc returned a non-null region of exactly bytes.len() writable bytes owned by
			// this arena, which cannot overlap the caller's slice.
			unsafe {
				copy_nonoverlapping(bytes.as_ptr(), ptr, bytes.len());
			}
		}
		ptr
	}

	pub fn clear(&mut self) {
		self.bump.reset();
	}
}

#[cfg(test)]
pub mod tests;
