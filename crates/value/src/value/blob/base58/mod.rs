// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::Blob;
use crate::{
	error::{BlobEncodingKind, TypeError, ValueError},
	fragment::Fragment,
	util::base58,
};

impl Blob {
	pub fn from_b58(fragment: Fragment) -> Result<Self, ValueError> {
		let b58_str = fragment.text();
		match base58::decode(b58_str) {
			Ok(bytes) => Ok(Blob::new(bytes)),
			Err(_) => Err(TypeError::BlobEncoding {
				kind: BlobEncodingKind::InvalidBase58,
				message: format!("Invalid base58 string: '{}'", fragment.text()),
				fragment,
			}
			.into()),
		}
	}

	pub fn to_b58(&self) -> String {
		base58::encode(self.as_bytes())
	}
}

#[cfg(test)]
pub mod tests;
