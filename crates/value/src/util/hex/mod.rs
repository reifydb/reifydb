// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error,
	fmt::{self, Write},
};

pub struct DisplayHex<'a>(&'a [u8]);

pub fn display(data: &[u8]) -> DisplayHex<'_> {
	DisplayHex(data)
}

impl fmt::Display for DisplayHex<'_> {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		for byte in self.0 {
			write!(f, "{:02x}", byte)?;
		}
		Ok(())
	}
}

pub fn encode(data: &[u8]) -> String {
	let mut result = String::with_capacity(data.len() * 2);
	for byte in data {
		write!(result, "{:02x}", byte).unwrap();
	}
	result
}

pub fn decode(hex: &str) -> Result<Vec<u8>, DecodeError> {
	let hex = hex.trim();

	if hex.is_empty() {
		return Ok(Vec::new());
	}

	if !hex.len().is_multiple_of(2) {
		return Err(DecodeError::OddLength);
	}

	let mut result = Vec::with_capacity(hex.len() / 2);

	for chunk in hex.as_bytes().chunks(2) {
		let high = decode_hex_digit(chunk[0])?;
		let low = decode_hex_digit(chunk[1])?;
		result.push((high << 4) | low);
	}

	Ok(result)
}

fn decode_hex_digit(byte: u8) -> Result<u8, DecodeError> {
	match byte {
		b'0'..=b'9' => Ok(byte - b'0'),
		b'a'..=b'f' => Ok(byte - b'a' + 10),
		b'A'..=b'F' => Ok(byte - b'A' + 10),
		_ => Err(DecodeError::InvalidCharacter(byte as char)),
	}
}

#[derive(Debug)]
pub enum DecodeError {
	InvalidCharacter(char),
	OddLength,
}

impl fmt::Display for DecodeError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			DecodeError::InvalidCharacter(ch) => {
				write!(f, "Invalid hex character: '{}'", ch)
			}
			DecodeError::OddLength => {
				write!(f, "Hex string has odd length")
			}
		}
	}
}

impl error::Error for DecodeError {}

#[cfg(test)]
pub mod tests;
