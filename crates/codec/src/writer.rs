// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{error::EncodeError, nesting_depth::NestingDepth};

pub struct Writer<'a> {
	buf: &'a mut Vec<u8>,
	depth: u16,
}

impl<'a> Writer<'a> {
	pub fn new(buf: &'a mut Vec<u8>) -> Self {
		Self {
			buf,
			depth: 0,
		}
	}

	pub fn u8(&mut self, byte: u8) {
		self.buf.push(byte);
	}

	pub fn bytes(&mut self, bytes: &[u8]) {
		self.buf.extend_from_slice(bytes);
	}

	pub fn nested<T>(&mut self, f: impl FnOnce(&mut Self) -> Result<T, EncodeError>) -> Result<T, EncodeError> {
		if self.depth >= NestingDepth::MAX.depth() {
			return Err(EncodeError::MaxDepthExceeded);
		}
		self.depth += 1;
		let result = f(self);
		self.depth -= 1;
		result
	}
}
