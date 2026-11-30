// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::Blob;
use crate::{
	error::{BlobEncodingKind, TypeError, ValueError},
	fragment::Fragment,
};

impl Blob {
	pub fn from_utf8(fragment: Fragment) -> Self {
		let utf8_str = fragment.text();
		Blob::new(utf8_str.as_bytes().to_vec())
	}

	pub fn to_utf8(&self) -> Result<String, ValueError> {
		match str::from_utf8(self.as_bytes()) {
			Ok(s) => Ok(s.to_string()),
			Err(e) => Err(TypeError::BlobEncoding {
				kind: BlobEncodingKind::InvalidUtf8Sequence {
					error: e.to_string(),
				},
				message: format!("Invalid UTF-8 sequence in BLOB: {}", e),
				fragment: Fragment::internal(e.to_string()),
			}
			.into()),
		}
	}

	pub fn to_utf8_lossy(&self) -> String {
		String::from_utf8_lossy(self.as_bytes()).to_string()
	}

	#[allow(clippy::should_implement_trait)]
	pub fn from_str(fragment: Fragment) -> Self {
		Self::from_utf8(fragment)
	}
}

#[cfg(test)]
pub mod tests;
