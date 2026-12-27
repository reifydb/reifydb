// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{Diagnostic, number_descriptor::NumberOutOfRangeDescriptor, util::value_range},
	fragment::Fragment,
	value::value_type::ValueType,
};

pub(crate) fn invalid_number_format(target: ValueType, fragment: Fragment) -> Diagnostic {
	let label = Some(format!("'{}' is not a valid {} number", fragment.text(), target));
	let (help, notes) = match target {
		ValueType::Float32 | ValueType::Float64 => (
			"use decimal format (e.g., 123.45, -67.89, 1.23e-4)".to_string(),
			vec!["valid: 123.45".to_string(), "valid: -67.89".to_string(), "valid: 1.23e-4".to_string()],
		),
		ValueType::Int8
		| ValueType::Int16
		| ValueType::Int32
		| ValueType::Int64
		| ValueType::Int128
		| ValueType::Uint8
		| ValueType::Uint16
		| ValueType::Uint32
		| ValueType::Uint64
		| ValueType::Uint128 => (
			"use integer format (e.g., 123, -456) or decimal that can be truncated".to_string(),
			vec!["valid: 123".to_string(), "valid: -456".to_string(), "truncated: 123.7 → 123".to_string()],
		),
		_ => ("ensure the value is a valid number".to_string(), vec!["use a proper number format".to_string()]),
	};

	Diagnostic {
		code: "NUMBER_001".to_string(),
		rql: None,
		message: "invalid number format".to_string(),
		fragment,
		label,
		help: Some(help),
		notes,
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn number_out_of_range(
	target: ValueType,
	fragment: Fragment,
	descriptor: Option<NumberOutOfRangeDescriptor>,
) -> Diagnostic {
	let range = value_range(target.clone());

	let label = if let Some(ref desc) = descriptor {
		Some(format!(
			"value '{}' exceeds the valid range for {} column {}",
			fragment.text(),
			desc.column_type.as_ref().unwrap_or(&target),
			desc.location_string()
		))
	} else {
		Some(format!("value '{}' exceeds the valid range for type {} ({})", fragment.text(), target, range))
	};

	let help = if let Some(ref desc) = descriptor {
		if desc.namespace.is_some() && desc.table.is_some() {
			Some(format!("use a value within range {} or modify column {}", range, desc.location_string()))
		} else {
			Some(format!("use a value within range {} or use a wider type", range))
		}
	} else {
		Some(format!("use a value within range {} or use a wider type", range))
	};

	Diagnostic {
		code: "NUMBER_002".to_string(),
		rql: None,
		message: "number out of range".to_string(),
		fragment,
		label,
		help,
		notes: vec![format!("valid range: {}", range)],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn nan_not_allowed() -> Diagnostic {
	Diagnostic {
		code: "NUMBER_003".to_string(),
		rql: None,
		message: "NaN not allowed".to_string(),
		fragment: Fragment::None,
		label: Some("NaN (Not a Number) values are not permitted".to_string()),
		help: Some("use a finite number or none instead".to_string()),
		notes: vec![],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn integer_precision_loss(object_type: ValueType, target: ValueType, fragment: Fragment) -> Diagnostic {
	let is_signed = object_type.is_signed_integer();
	let (limit_min, limit_max) = match target {
		ValueType::Float32 => {
			if is_signed {
				("-16_777_216 (-2^24)", "16_777_216 (2^24)")
			} else {
				("0", "16_777_216 (2^24)")
			}
		}
		ValueType::Float64 => {
			if is_signed {
				("-9_007_199_254_740_992 (-2^53)", "9_007_199_254_740_992 (2^53)")
			} else {
				("0", "9_007_199_254_740_992 (2^53)")
			}
		}
		_ => unreachable!("IntegerPrecisionLoss should only be used for float targets"),
	};

	let label = Some(format!(
		"converting '{}' from {} to {} would lose precision",
		fragment.text(),
		object_type,
		target
	));

	Diagnostic {
		code: "NUMBER_004".to_string(),
		rql: None,
		message: "too large for precise float conversion".to_string(),
		fragment,
		label,
		help: None,
		notes: vec![
			format!("{} can only represent from {} to {} precisely", target, limit_min, limit_max),
			"consider using a different numeric type if exact precision is required".to_string(),
		],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn decimal_scale_exceeds_precision(scale: u8, precision: u8, fragment: Fragment) -> Diagnostic {
	let label = Some(format!("scale ({}) cannot be greater than precision ({})", scale, precision));
	Diagnostic {
		code: "NUMBER_005".to_string(),
		rql: None,
		message: "decimal scale exceeds precision".to_string(),
		fragment,
		label,
		help: Some(format!("use a scale value between 0 and {} or increase precision", precision)),
		notes: vec![
			format!("current precision: {}", precision),
			format!("current scale: {}", scale),
			"scale represents the number of digits after the decimal point".to_string(),
			"precision represents the total number of significant digits".to_string(),
		],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn decimal_precision_invalid(precision: u8) -> Diagnostic {
	let label = Some(format!("precision ({}) must be between 1 and 76", precision));
	Diagnostic {
		code: "NUMBER_006".to_string(),
		rql: None,
		message: "invalid decimal precision".to_string(),
		fragment: Fragment::None,
		label,
		help: Some("use a precision value between 1 and 76".to_string()),
		notes: vec![
			format!("current precision: {}", precision),
			"precision represents the total number of significant digits".to_string(),
		],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn integer_conversion(message: String) -> Diagnostic {
	Diagnostic {
		code: "CONV_003".to_string(),
		rql: None,
		message: format!("Integer conversion error: {}", message),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Check integer range limits".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
