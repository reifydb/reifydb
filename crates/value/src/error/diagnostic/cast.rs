// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{BlobEncodingKind, ConstraintKind, Diagnostic},
	fragment::Fragment,
	value::value_type::ValueType,
};

pub(crate) fn unsupported_cast(from: ValueType, to: ValueType, fragment: Fragment) -> Diagnostic {
	let label = Some(format!("cannot cast {} of type {} to {}", fragment.text(), from, to));
	Diagnostic {
		code: "CAST_001".to_string(),
		rql: None,
		message: format!("unsupported cast from {} to {}", from, to),
		fragment,
		label,
		help: Some("ensure the source and target types are compatible for casting".to_string()),
		notes: vec!["supported casts include: numeric to numeric, string to temporal, boolean to numeric"
			.to_string()],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn constraint_violation(kind: ConstraintKind, message: String, fragment: Fragment) -> Diagnostic {
	let (code, help) = match &kind {
		ConstraintKind::Utf8BytesMax {
			max,
			..
		} => (
			"CONSTRAINT_001",
			format!(
				"The UTF8 field is constrained to a maximum of {} bytes. Consider shortening the text or increasing the constraint.",
				max
			),
		),
		ConstraintKind::BlobBytesMax {
			max,
			..
		} => (
			"CONSTRAINT_002",
			format!(
				"The BLOB field is constrained to a maximum of {} bytes. Consider reducing the data size or increasing the constraint.",
				max
			),
		),
		ConstraintKind::DecimalPrecision {
			max,
			..
		} => (
			"CONSTRAINT_005",
			format!(
				"The DECIMAL field is constrained to a maximum precision of {} digits. Consider using a smaller number or increasing the precision constraint.",
				max
			),
		),
		ConstraintKind::DecimalScale {
			max,
			..
		} => (
			"CONSTRAINT_006",
			format!(
				"The DECIMAL field has a scale of {} fraction digits and a write is never rounded. Round the value explicitly or increase the scale.",
				max
			),
		),
		ConstraintKind::NoneNotAllowed {
			column_type,
		} => (
			"CONSTRAINT_007",
			format!(
				"The column type is {} which does not accept none. Use Option({}) if the column should be optional.",
				column_type, column_type
			),
		),
	};

	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		column: None,
		fragment,
		label: Some("constraint violation".to_string()),
		help: Some(help),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn invalid_boolean_format(fragment: Fragment) -> Diagnostic {
	let value = fragment.text().to_string();
	let label = Some(format!("expected 'true' or 'false', found '{}'", value));
	Diagnostic {
		code: "BOOLEAN_001".to_string(),
		rql: None,
		message: "invalid boolean format".to_string(),
		fragment,
		label,
		help: Some("use 'true' or 'false'".to_string()),
		notes: vec!["valid: true, TRUE".to_string(), "valid: false, FALSE".to_string()],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn empty_boolean_value(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "BOOLEAN_002".to_string(),
		rql: None,
		message: "empty boolean value".to_string(),
		fragment,
		label: Some("boolean value cannot be empty".to_string()),
		help: Some("provide either 'true' or 'false'".to_string()),
		notes: vec!["valid: true".to_string(), "valid: false".to_string()],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn invalid_number_boolean(fragment: Fragment) -> Diagnostic {
	let value = fragment.text().to_string();
	let label = Some(format!("number '{}' cannot be cast to boolean, only 1 or 0 are allowed", value));
	Diagnostic {
		code: "BOOLEAN_003".to_string(),
		rql: None,
		message: "invalid boolean".to_string(),
		fragment,
		label,
		help: Some("use 1 for true or 0 for false".to_string()),
		notes: vec![
			"valid: 1 → true".to_string(),
			"valid: 0 → false".to_string(),
			"invalid: any other number".to_string(),
		],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn invalid_uuid4_format(fragment: Fragment) -> Diagnostic {
	let label = Some(format!("'{}' is not a valid UUID v4", fragment.text()));
	Diagnostic {
		code: "UUID_001".to_string(),
		rql: None,
		message: "invalid UUID v4 format".to_string(),
		fragment,
		label,
		help: Some("use UUID v4 format (e.g., 550e8400-e29b-41d4-a716-446655440000)".to_string()),
		notes: vec![
			"valid: 550e8400-e29b-41d4-a716-446655440000".to_string(),
			"valid: f47ac10b-58cc-4372-a567-0e02b2c3d479".to_string(),
			"UUID v4 uses random or pseudo-random numbers".to_string(),
		],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn invalid_uuid7_format(fragment: Fragment) -> Diagnostic {
	let label = Some(format!("'{}' is not a valid UUID v7", fragment.text()));
	Diagnostic {
		code: "UUID_002".to_string(),
		rql: None,
		message: "invalid UUID v7 format".to_string(),
		fragment,
		label,
		help: Some("use UUID v7 format (e.g., 017f22e2-79b0-7cc3-98c4-dc0c0c07398f)".to_string()),
		notes: vec![
			"valid: 017f22e2-79b0-7cc3-98c4-dc0c0c07398f".to_string(),
			"valid: 01854d6e-bd60-7b28-a3c7-6b4ad2c4e2e8".to_string(),
			"UUID v7 uses timestamp-based generation".to_string(),
		],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn blob_encoding(kind: BlobEncodingKind, message: String, fragment: Fragment) -> Diagnostic {
	let (code, label, help) = match &kind {
			BlobEncodingKind::InvalidHex => (
				"BLOB_001",
				Some("Invalid hex characters found".to_string()),
				Some("Hex strings should only contain 0-9, a-f, A-F characters".to_string()),
			),
			BlobEncodingKind::InvalidBase64 => (
				"BLOB_002",
				Some("Invalid base64 encoding found".to_string()),
				Some("Base64 strings should only contain A-Z, a-z, 0-9, +, / and = padding".to_string()),
			),
			BlobEncodingKind::InvalidBase64Url => (
				"BLOB_003",
				Some("Invalid base64url encoding found".to_string()),
				Some("Base64url strings should only contain A-Z, a-z, 0-9, -, _ characters".to_string()),
			),
			BlobEncodingKind::InvalidBase58 => (
				"BLOB_005",
				Some("Invalid base58 encoding found".to_string()),
				Some("Base58 strings should only contain 1-9, A-H, J-N, P-Z, a-k, m-z characters".to_string()),
			),
			BlobEncodingKind::InvalidUtf8Sequence { .. } => (
				"BLOB_004",
				Some("BLOB contains invalid UTF-8 bytes".to_string()),
				Some("Use to_utf8_lossy() if you want to replace invalid sequences with replacement characters".to_string()),
			),
		};

	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		column: None,
		fragment,
		label,
		help,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn array_conversion(message: String) -> Diagnostic {
	Diagnostic {
		code: "CONV_001".to_string(),
		rql: None,
		message: format!("Array conversion error: {}", message),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Check array size requirements".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn utf8_conversion(message: String) -> Diagnostic {
	Diagnostic {
		code: "CONV_002".to_string(),
		rql: None,
		message: format!("UTF-8 conversion error: {}", message),
		column: None,
		fragment: Fragment::None,
		label: None,
		help: Some("Check string encoding".to_string()),
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
