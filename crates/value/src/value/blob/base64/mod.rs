// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::Blob;
use crate::{
	error::{BlobEncodingKind, TypeError, ValueError},
	fragment::Fragment,
	util::base64::engine::general_purpose,
};

impl Blob {
	pub fn from_b64(fragment: Fragment) -> Result<Self, ValueError> {
		let b64_str = fragment.text();

		match general_purpose::STANDARD.decode(b64_str) {
			Ok(bytes) => Ok(Blob::new(bytes)),
			Err(_) => match general_purpose::STANDARD_NO_PAD.decode(b64_str) {
				Ok(bytes) => Ok(Blob::new(bytes)),
				Err(_) => Err(TypeError::BlobEncoding {
					kind: BlobEncodingKind::InvalidBase64,
					message: format!("Invalid base64 string: '{}'", fragment.text()),
					fragment,
				}
				.into()),
			},
		}
	}

	pub fn from_b64url(fragment: Fragment) -> Result<Self, ValueError> {
		let b64url_str = fragment.text();
		match general_purpose::URL_SAFE_NO_PAD.decode(b64url_str) {
			Ok(bytes) => Ok(Blob::new(bytes)),
			Err(_) => Err(TypeError::BlobEncoding {
				kind: BlobEncodingKind::InvalidBase64Url,
				message: format!("Invalid base64url string: '{}'", fragment.text()),
				fragment,
			}
			.into()),
		}
	}

	pub fn to_b64(&self) -> String {
		general_purpose::STANDARD.encode(self.as_bytes())
	}

	pub fn to_b64url(&self) -> String {
		general_purpose::URL_SAFE_NO_PAD.encode(self.as_bytes())
	}
}

#[cfg(test)]
pub mod tests;
