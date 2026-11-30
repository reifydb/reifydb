// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use super::Blob;
use crate::{
	error::{BlobEncodingKind, TypeError, ValueError},
	fragment::Fragment,
	util::hex::{decode, encode},
};

impl Blob {
	pub fn from_hex(fragment: Fragment) -> Result<Self, ValueError> {
		let hex_str = fragment.text();
		let clean_hex = if hex_str.starts_with("0x") || hex_str.starts_with("0X") {
			&hex_str[2..]
		} else {
			hex_str
		};

		match decode(clean_hex) {
			Ok(bytes) => Ok(Blob::new(bytes)),
			Err(_) => Err(TypeError::BlobEncoding {
				kind: BlobEncodingKind::InvalidHex,
				message: format!("Invalid hexadecimal string: '{}'", fragment.text()),
				fragment,
			}
			.into()),
		}
	}

	pub fn to_hex(&self) -> String {
		format!("0x{}", encode(self.as_bytes()))
	}
}

#[cfg(test)]
pub mod tests;
