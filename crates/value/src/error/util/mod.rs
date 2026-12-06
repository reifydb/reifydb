// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::borrow::Cow;

use crate::value::value_type::ValueType;

pub fn value_max(value: ValueType) -> Cow<'static, str> {
	match value {
		ValueType::Decimal {
			precision,
			scale,
		} => Cow::Owned(nines(precision.value(), scale.value())),
		ValueType::Option(inner) => value_max(*inner),
		other => Cow::Borrowed(fixed_max(other)),
	}
}

pub fn value_range(value: ValueType) -> Cow<'static, str> {
	match value {
		ValueType::Decimal {
			precision,
			scale,
		} => {
			let max = nines(precision.value(), scale.value());
			Cow::Owned(format!("-{max} to {max}"))
		}
		ValueType::Option(inner) => value_range(*inner),
		other => Cow::Borrowed(fixed_range(other)),
	}
}

fn nines(precision: u8, scale: u8) -> String {
	let integer_digits = precision.saturating_sub(scale) as usize;
	let integer = if integer_digits == 0 {
		"0".to_string()
	} else {
		let digits = "9".repeat(integer_digits);
		let mut grouped = String::with_capacity(digits.len() + digits.len() / 3);
		for (index, digit) in digits.chars().enumerate() {
			if index > 0 && (digits.len() - index).is_multiple_of(3) {
				grouped.push('_');
			}
			grouped.push(digit);
		}
		grouped
	};
	if scale == 0 {
		integer
	} else {
		format!("{integer}.{}", "9".repeat(scale as usize))
	}
}

fn fixed_max(value: ValueType) -> &'static str {
	match value {
		ValueType::Bool | ValueType::Enum(_) => unreachable!(),
		ValueType::Float32 => "+3.4e38",
		ValueType::Float64 => "+1.8e308",
		ValueType::Int8 => "127",
		ValueType::Int16 => "32_767",
		ValueType::Int32 => "2_147_483_647",
		ValueType::Int64 => "9_223_372_036_854_775_807",
		ValueType::Int128 => "170_141_183_460_469_231_731_687_303_715_884_105_727",
		ValueType::Utf8 => unreachable!(),
		ValueType::Uint8 => "255",
		ValueType::Uint16 => "65_535",
		ValueType::Uint32 => "4_294_967_295",
		ValueType::Uint64 => "18_446_744_073_709_551_615",
		ValueType::Uint128 => "340_282_366_920_938_463_463_374_607_431_768_211_455",
		ValueType::Date => unreachable!(),
		ValueType::DateTime => unreachable!(),
		ValueType::Time => unreachable!(),
		ValueType::Duration => unreachable!(),
		ValueType::IdentityId => unreachable!(),
		ValueType::Uuid4 => unreachable!(),
		ValueType::Uuid7 => unreachable!(),
		ValueType::Blob => unreachable!(),
		ValueType::Decimal {
			..
		} => unreachable!(),
		ValueType::Option(_) => unreachable!(),
		ValueType::Any => unreachable!(),
		ValueType::DictionaryId => unreachable!(),
		ValueType::List(_) => unreachable!(),
		ValueType::Record(_) => unreachable!(),
		ValueType::Tuple(_) => unreachable!(),
		ValueType::Digest {
			..
		} => unreachable!(),
	}
}

fn fixed_range(value: ValueType) -> &'static str {
	match value {
		ValueType::Bool | ValueType::Enum(_) => unreachable!(),
		ValueType::Float32 => "-3.4e38 to +3.4e38",
		ValueType::Float64 => "-1.8e308 to +1.8e308",
		ValueType::Int8 => "-128 to 127",
		ValueType::Int16 => "-32_768 to 32_767",
		ValueType::Int32 => "-2_147_483_648 to 2_147_483_647",
		ValueType::Int64 => "-9_223_372_036_854_775_808 to 9_223_372_036_854_775_807",
		ValueType::Int128 => {
			"-170_141_183_460_469_231_731_687_303_715_884_105_728 to 170_141_183_460_469_231_731_687_303_715_884_105_727"
		}
		ValueType::Utf8 => unreachable!(),
		ValueType::Uint8 => "0 to 255",
		ValueType::Uint16 => "0 to 65_535",
		ValueType::Uint32 => "0 to 4_294_967_295",
		ValueType::Uint64 => "0 to 18_446_744_073_709_551_615",
		ValueType::Uint128 => "0 to 340_282_366_920_938_463_463_374_607_431_768_211_455",
		ValueType::Date => unreachable!(),
		ValueType::DateTime => unreachable!(),
		ValueType::Time => unreachable!(),
		ValueType::Duration => unreachable!(),
		ValueType::IdentityId => unreachable!(),
		ValueType::Uuid4 => unreachable!(),
		ValueType::Uuid7 => unreachable!(),
		ValueType::Blob => unreachable!(),
		ValueType::Decimal {
			..
		} => unreachable!(),
		ValueType::Option(_) => unreachable!(),
		ValueType::Any => unreachable!(),
		ValueType::DictionaryId => unreachable!(),
		ValueType::List(_) => unreachable!(),
		ValueType::Record(_) => unreachable!(),
		ValueType::Tuple(_) => unreachable!(),
		ValueType::Digest {
			..
		} => unreachable!(),
	}
}

#[cfg(test)]
pub mod tests;
