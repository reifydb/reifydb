// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	fragment::Fragment,
	value::{
		digest::{DigestError, accuracy_ppm::AccuracyPpm},
		number::parse::parse_float,
	},
};

pub fn parse_accuracy(text: &str) -> Result<u32, DigestError> {
	let text = text.replace('_', "");
	let (negative, unsigned) = match text.strip_prefix('-') {
		Some(rest) => (true, rest),
		None => (false, text.as_str()),
	};
	let (mantissa, exponent) = match unsigned.find(['e', 'E']) {
		Some(at) => (&unsigned[..at], parse_exponent(&unsigned[at + 1..])?),
		None => (unsigned, 0),
	};
	let (whole, fraction) = mantissa.split_once('.').unwrap_or((mantissa, ""));
	if (whole.is_empty() && fraction.is_empty()) || !is_digits(whole) || !is_digits(fraction) {
		return Err(DigestError::AccuracyNotANumber);
	}
	let digits = format!("{whole}{fraction}");
	let significant = digits.trim_start_matches('0');
	if significant.is_empty() {
		return Err(DigestError::AccuracyOutOfRange);
	}
	let trimmed = significant.trim_end_matches('0');
	let shift = exponent
		.saturating_sub(fraction.len() as i64)
		.saturating_add((significant.len() - trimmed.len()) as i64)
		.saturating_add(6);
	if shift < 0 {
		return Err(DigestError::AccuracyNotWholePpm);
	}
	if negative || (trimmed.len() as i64).saturating_add(shift) > 6 {
		return Err(DigestError::AccuracyOutOfRange);
	}
	let ppm = trimmed.bytes().fold(0u32, |ppm, digit| ppm * 10 + u32::from(digit - b'0')) * 10u32.pow(shift as u32);
	if !(AccuracyPpm::MIN.ppm()..=AccuracyPpm::MAX.ppm()).contains(&ppm) {
		return Err(DigestError::AccuracyOutOfRange);
	}
	Ok(ppm)
}

pub fn parse_percentile(fragment: Fragment) -> Result<f64, DigestError> {
	let p = parse_float::<f64>(fragment).map_err(DigestError::PercentileNotANumber)?;
	if !(0.0..=1.0).contains(&p) {
		return Err(DigestError::PercentileOutOfRange);
	}
	Ok(p)
}

fn parse_exponent(text: &str) -> Result<i64, DigestError> {
	let (negative, digits) = match text.as_bytes().first() {
		Some(b'-') => (true, &text[1..]),
		Some(b'+') => (false, &text[1..]),
		_ => (false, text),
	};
	if digits.is_empty() || !is_digits(digits) {
		return Err(DigestError::AccuracyNotANumber);
	}
	let magnitude = digits
		.bytes()
		.fold(0i64, |magnitude, digit| magnitude.saturating_mul(10).saturating_add(i64::from(digit - b'0')));
	Ok(if negative {
		-magnitude
	} else {
		magnitude
	})
}

fn is_digits(text: &str) -> bool {
	text.bytes().all(|byte| byte.is_ascii_digit())
}

#[cfg(test)]
mod tests;
