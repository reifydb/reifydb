// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::{error::Diagnostic, fragment::Fragment, value::value_type::type_spec::TypeSpec};

pub(crate) fn unrecognized_type(fragment: Fragment) -> Diagnostic {
	let type_name = fragment.text().to_string();
	Diagnostic {
		code: "AST_008".to_string(),
		rql: None,
		message: format!("cannot find type `{}`", &type_name),
		fragment,
		label: Some("type not found".to_string()),
		help: None,
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn unsupported_type_parameters(fragment: Fragment) -> Diagnostic {
	let type_name = fragment.text().to_string();
	Diagnostic {
			code: "AST_012".to_string(),
			rql: None,
			message: format!("type `{}` does not accept these parameters", &type_name),
			fragment,
			label: Some("unsupported type parameters".to_string()),
			help: Some("Only utf8 and blob take a byte limit, e.g. utf8(255), decimal takes precision and scale, e.g. decimal(10,2), and digest takes an input type and an accuracy, e.g. digest(float64, 0.01)".to_string()),
			column: None,
			notes: vec![],
			cause: None,
			operator_chain: None,
		}
}

pub(crate) fn digest_input_type_unsupported(inner: TypeSpec, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_013".to_string(),
		rql: None,
		message: format!("digest not supported for {}", inner),
		fragment,
		label: Some("unsupported digest input type".to_string()),
		help: Some(
			"A digest takes an int, uint, float or duration input, e.g. digest(float64, 0.01)".to_string()
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn digest_accuracy_out_of_range(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_014".to_string(),
		rql: None,
		message: "accuracy must be between 0.001 and 0.1".to_string(),
		fragment,
		label: Some("accuracy out of range".to_string()),
		help: Some("Write an accuracy from 0.001 to 0.1, e.g. digest(float64, 0.01)".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn digest_accuracy_not_whole_ppm(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_015".to_string(),
		rql: None,
		message: "accuracy must be a whole number of parts per million".to_string(),
		fragment,
		label: Some("accuracy has too many decimal places".to_string()),
		help: Some(
			"Write the accuracy with at most six decimal places, e.g. digest(float64, 0.0125)".to_string()
		),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn digest_accuracy_not_a_number(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_016".to_string(),
		rql: None,
		message: "accuracy must be a number".to_string(),
		fragment,
		label: Some("not a number".to_string()),
		help: Some("Write the accuracy as a number literal, e.g. digest(float64, 0.01)".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn digest_accuracy_missing(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_017".to_string(),
		rql: None,
		message: "digest needs an input type and an accuracy".to_string(),
		fragment,
		label: Some("accuracy missing".to_string()),
		help: Some("Write digest(<input type>, <accuracy>), e.g. digest(float64, 0.01)".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn digest_too_many_parameters(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_018".to_string(),
		rql: None,
		message: "digest takes an input type and an accuracy only".to_string(),
		fragment,
		label: Some("unexpected parameter".to_string()),
		help: Some("Remove the extra parameter, e.g. digest(float64, 0.01)".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn digest_input_not_a_type(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_019".to_string(),
		rql: None,
		message: "digest input must be a type".to_string(),
		fragment,
		label: Some("not a type".to_string()),
		help: Some("Write the input type first, e.g. digest(float64, 0.01)".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn nested_option(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_020".to_string(),
		rql: None,
		message: "Option cannot wrap another Option".to_string(),
		fragment,
		label: Some("already optional".to_string()),
		help: Some("Write a single Option, e.g. Option(int32); none is the only missing value".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn list_item_missing(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_021".to_string(),
		rql: None,
		message: "list needs an item type".to_string(),
		fragment,
		label: Some("item type missing".to_string()),
		help: Some("Write list(<item type>), e.g. list(uuid7)".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn list_too_many_parameters(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_022".to_string(),
		rql: None,
		message: "list takes one item type only".to_string(),
		fragment,
		label: Some("unexpected parameter".to_string()),
		help: Some("Remove the extra parameter, e.g. list(uuid7)".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn list_item_not_a_type(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_023".to_string(),
		rql: None,
		message: "list item must be a type".to_string(),
		fragment,
		label: Some("not a type".to_string()),
		help: Some("Write the item type, e.g. list(uuid7)".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn list_item_not_scalar(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_024".to_string(),
		rql: None,
		message: "list item must be a scalar type".to_string(),
		fragment,
		label: Some("not a scalar".to_string()),
		help: Some("Use a scalar item type, e.g. list(uuid7)".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn list_item_constrained(fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "AST_025".to_string(),
		rql: None,
		message: "list item cannot carry a constraint".to_string(),
		fragment,
		label: Some("constraint not kept".to_string()),
		help: Some("Drop the item's parameters, e.g. list(utf8)".to_string()),
		column: None,
		notes: vec![],
		cause: None,
		operator_chain: None,
	}
}
