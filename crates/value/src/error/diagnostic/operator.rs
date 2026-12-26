// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use crate::{
	error::{BinaryOp, Diagnostic, LogicalOp, OperandCategory},
	fragment::Fragment,
	value::value_type::ValueType,
};

pub(crate) fn logical_operator_not_applicable(
	operator: LogicalOp,
	operand_category: OperandCategory,
	fragment: Fragment,
) -> Diagnostic {
	let code = match (&operator, &operand_category) {
		(LogicalOp::Not, OperandCategory::Number) => "OPERATOR_001",
		(LogicalOp::Not, OperandCategory::Text) => "OPERATOR_002",
		(LogicalOp::Not, OperandCategory::Temporal) => "OPERATOR_003",
		(LogicalOp::Not, OperandCategory::Uuid) => "OPERATOR_004",
		(LogicalOp::And, OperandCategory::Number) => "OPERATOR_005",
		(LogicalOp::And, OperandCategory::Text) => "OPERATOR_006",
		(LogicalOp::And, OperandCategory::Temporal) => "OPERATOR_007",
		(LogicalOp::And, OperandCategory::Uuid) => "OPERATOR_008",
		(LogicalOp::Or, OperandCategory::Number) => "OPERATOR_009",
		(LogicalOp::Or, OperandCategory::Text) => "OPERATOR_010",
		(LogicalOp::Or, OperandCategory::Temporal) => "OPERATOR_011",
		(LogicalOp::Or, OperandCategory::Uuid) => "OPERATOR_012",
		(LogicalOp::Xor, OperandCategory::Number) => "OPERATOR_013",
		(LogicalOp::Xor, OperandCategory::Text) => "OPERATOR_014",
		(LogicalOp::Xor, OperandCategory::Temporal) => "OPERATOR_015",
		(LogicalOp::Xor, OperandCategory::Uuid) => "OPERATOR_016",
		(LogicalOp::Not, OperandCategory::Other(_)) => "OPERATOR_029",
		(LogicalOp::And, OperandCategory::Other(_)) => "OPERATOR_030",
		(LogicalOp::Or, OperandCategory::Other(_)) => "OPERATOR_031",
		(LogicalOp::Xor, OperandCategory::Other(_)) => "OPERATOR_032",
	};

	let message = format!("Cannot apply {} operator to {}", operator, operand_category);
	let label = Some(format!(
		"logical operator on {} type",
		match &operand_category {
			OperandCategory::Number => "numeric",
			OperandCategory::Text => "text",
			OperandCategory::Temporal => "temporal",
			OperandCategory::Uuid => "UUID",
			OperandCategory::Other(_) => "non-boolean",
		}
	));

	let help = format!(
		"The {} operator can only be applied to boolean values. Consider using comparison operators{}first",
		operator,
		match &operator {
			LogicalOp::Not => " or casting to boolean ",
			_ => " ",
		}
	);

	let mut notes = vec![];
	match &operator {
		LogicalOp::Not => {
			notes.push(
					"NOT is a logical operator that inverts boolean values (true becomes false, false becomes true)"
						.to_string(),
				);
		}
		LogicalOp::And => {
			notes.push("AND is a logical operator that combines boolean values".to_string());
		}
		LogicalOp::Or => {
			notes.push("OR is a logical operator that combines boolean values".to_string());
		}
		LogicalOp::Xor => {
			notes.push(
					"XOR is a logical operator that performs exclusive or on boolean values".to_string(),
				);
		}
	}

	match (&operator, &operand_category) {
		(LogicalOp::Not, OperandCategory::Number) => {
			notes.push("For numeric negation, use the minus (-) operator instead".to_string());
			notes.push(
				"To convert numbers to boolean, use comparison operators like: value != 0".to_string()
			);
		}
		(LogicalOp::Not, OperandCategory::Text) => {
			notes.push(
				"To convert text to boolean, use comparison operators like: text != '...'".to_string()
			);
			notes.push("For string operations, use appropriate string functions instead".to_string());
		}
		(LogicalOp::Not, OperandCategory::Temporal) => {
			notes.push("To convert temporal values to boolean, use comparison operators like: date > '2023-01-01'".to_string());
			notes.push("Temporal types include Date, DateTime, Time, and Duration".to_string());
		}
		(LogicalOp::Not, OperandCategory::Uuid) => {
			notes.push(
				"To convert UUIDs to boolean, use comparison operators like: uuid == '...'".to_string()
			);
			notes.push("UUID types include Uuid4 and Uuid7".to_string());
		}
		(_, OperandCategory::Number) => {
			notes.push(
				"To convert numbers to boolean, use comparison operators like: value != 0".to_string()
			);
			match &operator {
				LogicalOp::And => notes.push(
					"For bitwise operations on integers, use the bitwise AND (&) operator instead"
						.to_string(),
				),
				LogicalOp::Or => notes.push(
					"For bitwise operations on integers, use the bitwise OR (|) operator instead"
						.to_string(),
				),
				LogicalOp::Xor => notes.push(
					"For bitwise operations on integers, use the bitwise XOR (^) operator instead"
						.to_string(),
				),
				_ => {}
			}
		}
		(_, OperandCategory::Text) => {
			notes.push(
				"To convert text to boolean, use comparison operators like: text != '...'".to_string()
			);
			match &operator {
				LogicalOp::And => notes.push(
					"For text concatenation, use the string concatenation operator (||) instead"
						.to_string(),
				),
				LogicalOp::Or => notes.push(
					"For text concatenation, use the string concatenation operator (+) instead"
						.to_string(),
				),
				LogicalOp::Xor => {
					notes.push("XOR returns true when exactly one operand is true".to_string())
				}
				_ => {}
			}
		}
		(_, OperandCategory::Temporal) => {
			notes.push("To convert temporal values to boolean, use comparison operators like: date > '2023-01-01'".to_string());
			notes.push("Temporal types include Date, DateTime, Time, and Duration".to_string());
		}
		(_, OperandCategory::Uuid) => {
			notes.push(
				"To convert UUIDs to boolean, use comparison operators like: uuid == '...'".to_string()
			);
			notes.push("UUID types include Uuid4 and Uuid7".to_string());
		}
		(_, OperandCategory::Other(_)) => {}
	}

	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		column: None,
		fragment,
		label,
		help: Some(help),
		notes,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn binary_operator_not_applicable(
	operator: BinaryOp,
	left: ValueType,
	right: ValueType,
	fragment: Fragment,
) -> Diagnostic {
	let code = match &operator {
		BinaryOp::Add => "OPERATOR_017",
		BinaryOp::Sub => "OPERATOR_018",
		BinaryOp::Mul => "OPERATOR_019",
		BinaryOp::Div => "OPERATOR_020",
		BinaryOp::Rem => "OPERATOR_021",
		BinaryOp::Equal => "OPERATOR_022",
		BinaryOp::NotEqual => "OPERATOR_023",
		BinaryOp::LessThan => "OPERATOR_024",
		BinaryOp::LessThanEqual => "OPERATOR_025",
		BinaryOp::GreaterThan => "OPERATOR_026",
		BinaryOp::GreaterThanEqual => "OPERATOR_027",
		BinaryOp::Between => "OPERATOR_028",
	};

	let sym = operator.symbol();
	let message = if matches!(&operator, BinaryOp::Between) {
		format!("Cannot apply '{}' operator to {} with range of {}", sym, left, right)
	} else {
		format!("Cannot apply '{}' operator to {} and {}", sym, left, right)
	};
	let label = Some(format!("'{}' operator on incompatible types", sym));

	let mut notes = if matches!(&operator, BinaryOp::Between) {
		vec![format!("Value is of type: {}", left), format!("Range bounds are of type: {}", right)]
	} else {
		vec![format!("Left operand is of type: {}", left), format!("Right operand is of type: {}", right)]
	};

	let comparison_note = match &operator {
		BinaryOp::Add | BinaryOp::Sub | BinaryOp::Mul | BinaryOp::Div | BinaryOp::Rem => {
			Some("Consider converting operands to compatible numeric types first".to_string())
		}
		BinaryOp::Equal => Some("Equality comparison is only supported between compatible types".to_string()),
		BinaryOp::NotEqual => {
			Some("Inequality comparison is only supported between compatible types".to_string())
		}
		BinaryOp::LessThan => {
			Some("Less than comparison is only supported between compatible types".to_string())
		}
		BinaryOp::LessThanEqual => {
			Some("Less than or equal comparison is only supported between compatible types".to_string())
		}
		BinaryOp::GreaterThan => {
			Some("Greater than comparison is only supported between compatible types".to_string())
		}
		BinaryOp::GreaterThanEqual => {
			Some("Greater than or equal comparison is only supported between compatible types".to_string())
		}
		BinaryOp::Between => Some("BETWEEN comparison is only supported between compatible types".to_string()),
	};
	if let Some(note) = comparison_note {
		notes.push(note);
	}

	Diagnostic {
		code: code.to_string(),
		rql: None,
		message,
		column: None,
		fragment,
		label,
		help: None,
		notes,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn division_by_zero(target: ValueType, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "NUMBER_007".to_string(),
		rql: None,
		message: "division by zero".to_string(),
		fragment,
		label: Some(format!("divisor evaluates to zero in {} arithmetic", target)),
		help: Some("ensure the divisor is non-zero before evaluating this expression".to_string()),
		notes: vec![],
		column: None,
		cause: None,
		operator_chain: None,
	}
}

pub(crate) fn text_too_large(max: usize, fragment: Fragment) -> Diagnostic {
	Diagnostic {
		code: "OPERATOR_033".to_string(),
		rql: None,
		message: format!("the text would be larger than {} bytes", max),
		fragment,
		label: Some("text grows past the limit".to_string()),
		help: Some("keep the parts in separate rows instead of adding them to one text".to_string()),
		notes: vec![],
		column: None,
		cause: None,
		operator_chain: None,
	}
}
