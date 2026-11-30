// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{error, fmt, iter};
const BASE58_CHARS: &[u8] = b"123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz";

pub fn encode(input: &[u8]) -> String {
	if input.is_empty() {
		return String::new();
	}

	let leading_zeros = input.iter().take_while(|&&b| b == 0).count();

	let mut bytes = input.to_vec();
	let mut result = Vec::new();

	while !bytes.iter().all(|&b| b == 0) {
		let mut remainder = 0u32;
		for byte in bytes.iter_mut() {
			let value = (remainder << 8) | (*byte as u32);
			*byte = (value / 58) as u8;
			remainder = value % 58;
		}
		result.push(BASE58_CHARS[remainder as usize]);
	}

	result.extend(iter::repeat_n(b'1', leading_zeros));

	result.reverse();
	String::from_utf8(result).unwrap()
}

pub fn decode(input: &str) -> Result<Vec<u8>, DecodeError> {
	if input.is_empty() {
		return Ok(Vec::new());
	}

	let leading_ones = input.chars().take_while(|&c| c == '1').count();

	let mut bytes: Vec<u8> = Vec::new();

	for ch in input.chars() {
		let value = char_to_value(ch)?;

		let mut carry = value as u32;
		for byte in bytes.iter_mut().rev() {
			let val = (*byte as u32) * 58 + carry;
			*byte = (val & 0xFF) as u8;
			carry = val >> 8;
		}

		while carry > 0 {
			bytes.insert(0, (carry & 0xFF) as u8);
			carry >>= 8;
		}
	}

	let mut result = vec![0u8; leading_ones];
	result.extend(bytes);

	Ok(result)
}

fn char_to_value(ch: char) -> Result<u8, DecodeError> {
	let byte = ch as u8;
	BASE58_CHARS.iter().position(|&b| b == byte).map(|pos| pos as u8).ok_or(DecodeError::InvalidCharacter(ch))
}

#[derive(Debug)]
pub enum DecodeError {
	InvalidCharacter(char),
}

impl fmt::Display for DecodeError {
	fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
		match self {
			DecodeError::InvalidCharacter(ch) => {
				write!(f, "Invalid base58 character: '{}'", ch)
			}
		}
	}
}

impl error::Error for DecodeError {}

#[cfg(test)]
pub mod tests;
