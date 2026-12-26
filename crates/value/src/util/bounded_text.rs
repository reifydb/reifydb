// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt;

use crate::value::TEXT_BYTES_MAX;

#[derive(Default)]
pub struct BoundedText {
	text: String,
}

impl BoundedText {
	pub fn write(write: impl FnOnce(&mut Self) -> fmt::Result) -> Option<String> {
		let mut out = Self::default();
		write(&mut out).ok().map(|()| out.text)
	}
}

impl fmt::Write for BoundedText {
	fn write_str(&mut self, part: &str) -> fmt::Result {
		if part.len() > TEXT_BYTES_MAX - self.text.len() {
			return Err(fmt::Error);
		}
		self.text.push_str(part);
		Ok(())
	}
}
