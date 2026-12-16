// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use ethnum::I256;
use reifydb_value::{
	error::ValueError,
	value::{
		constraint::precision::Precision,
		decimal::{
			Decimal,
			unscaled::{digits, in_range, pow10},
		},
		value_type::ValueType,
	},
};

use super::{KeyDeserializer, key_error};
use crate::key::{DECIMAL_EXPONENT_BIAS, DECIMAL_NEGATIVE, DECIMAL_POSITIVE, DECIMAL_TERMINATOR, DECIMAL_ZERO};

impl KeyDeserializer<'_> {
	pub(crate) fn read_decimal(&mut self, expected: &ValueType) -> Result<Decimal, ValueError> {
		let (unscaled, scale) = match !self.read_exact(1)?[0] {
			DECIMAL_ZERO => (I256::ZERO, 0u8),
			sign @ (DECIMAL_NEGATIVE | DECIMAL_POSITIVE) => {
				let flip = if sign == DECIMAL_NEGATIVE {
					0xff
				} else {
					0x00
				};
				let exponent_bytes: [u8; 2] = self.read_exact(2)?.try_into()?;
				let exponent = (u16::from_be_bytes(exponent_bytes.map(|byte| !byte ^ flip))
					^ DECIMAL_EXPONENT_BIAS) as i16;
				let (magnitude, count) = self.read_decimal_digits(flip)?;
				let (magnitude, scale) = match exponent.checked_sub(count) {
					Some(shift) if shift >= 0 => {
						let factor = u8::try_from(shift).ok().and_then(pow10);
						let magnitude = factor
							.and_then(|factor| magnitude.checked_mul(factor))
							.filter(|magnitude| in_range(*magnitude))
							.ok_or_else(|| {
								key_error(format!(
									"decimal exponent {exponent} overflows the decimal range"
								))
							})?;
						(magnitude, 0u8)
					}
					Some(shift) => (
						magnitude,
						u8::try_from(-i32::from(shift)).map_err(|_| {
							key_error(format!(
								"decimal exponent {exponent} has too large a scale"
							))
						})?,
					),
					None => {
						return Err(key_error(format!(
							"decimal exponent {exponent} is out of range"
						)));
					}
				};
				if sign == DECIMAL_NEGATIVE {
					(-magnitude, scale)
				} else {
					(magnitude, scale)
				}
			}
			other => {
				return Err(key_error(format!(
					"invalid decimal sign byte 0x{other:02x} at offset {}",
					self.offset - 1
				)));
			}
		};
		let (unscaled, scale, precision) = match expected {
			ValueType::Decimal {
				precision,
				scale: target,
			} => {
				let target = target.value();
				let unscaled = target
					.checked_sub(scale)
					.and_then(pow10)
					.and_then(|factor| unscaled.checked_mul(factor))
					.ok_or_else(|| {
						key_error(format!(
							"decimal {unscaled}e-{scale} cannot be represented exactly at scale {target}"
						))
					})?;
				(unscaled, target, *precision)
			}
			_ => {
				let precision = digits(unscaled).max(scale).max(1);
				let precision = Precision::try_new(precision).map_err(|_| {
					key_error(format!("decimal {unscaled}e-{scale} needs precision {precision}"))
				})?;
				(unscaled, scale, precision)
			}
		};
		Decimal::from_parts(unscaled, scale, precision).ok_or_else(|| {
			key_error(format!(
				"decimal {unscaled}e-{scale} does not fit precision {} and scale {scale}",
				precision.value()
			))
		})
	}

	fn read_decimal_digits(&mut self, flip: u8) -> Result<(I256, i16), ValueError> {
		let mut magnitude = I256::ZERO;
		let mut count = 0i16;
		let mut last = 0u8;
		loop {
			let byte = !self.read_exact(1)?[0] ^ flip;
			if byte == DECIMAL_TERMINATOR {
				break;
			}
			if !(1..=10).contains(&byte) {
				return Err(key_error(format!(
					"invalid decimal digit byte 0x{byte:02x} at offset {}",
					self.offset - 1
				)));
			}
			let digit = byte - 1;
			if count == 0 && digit == 0 {
				return Err(key_error(format!(
					"decimal has a leading zero digit at offset {}",
					self.offset - 1
				)));
			}
			magnitude = magnitude
				.checked_mul(I256::new(10))
				.and_then(|magnitude| magnitude.checked_add(I256::new(i128::from(digit))))
				.filter(|magnitude| in_range(*magnitude))
				.ok_or_else(|| key_error("decimal digits overflow the decimal range".to_string()))?;
			count += 1;
			last = digit;
		}
		if count == 0 {
			return Err(key_error(format!("decimal has no digits before offset {}", self.offset)));
		}
		if last == 0 {
			return Err(key_error(format!(
				"decimal has a trailing zero digit before offset {}",
				self.offset
			)));
		}
		Ok((magnitude, count))
	}
}
