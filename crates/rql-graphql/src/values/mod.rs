// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use thiserror::Error;

use crate::{
	TypeAt,
	check::Checked,
	compiler::compiler::LEVELS_MAX,
	document::{
		Definition, Document,
		executable::{FragmentDefinition, OperationDefinition, VariableDefinition},
		position::{Pos, Positioned},
	},
	schema::Schema,
	values::coerce::{coerce_default, coerce_variable},
};

pub mod coerce;
pub(crate) mod given;
pub(crate) mod scalar;

#[derive(Debug, Clone, PartialEq)]
pub enum InputValue {
	Null,
	Boolean(bool),
	Number(String),
	String(String),
	Enum(String),
	List(Vec<InputValue>),
	Object(Vec<(String, InputValue)>),
}

#[derive(Error, Debug, Clone, PartialEq, Eq)]
pub enum RequestError {
	#[error("the document has no operation")]
	NoOperation,
	#[error("the document has several operations, the request must name one")]
	SeveralOperations,
	#[error("the document has no operation '{name}'")]
	UnknownOperation {
		name: String,
	},
	#[error("variable '${name}' at {pos} needs a value")]
	MissingVariable {
		name: String,
		pos: Pos,
	},
	#[error("variable '${name}' at {pos}: expected {expected}")]
	WrongVariable {
		name: String,
		expected: String,
		pos: Pos,
	},
	#[error("more than {max} nested levels at {pos}")]
	TooManyLevels {
		max: usize,
		pos: Pos,
	},
}

impl RequestError {
	pub(crate) fn position(&self) -> Option<Pos> {
		match self {
			RequestError::NoOperation
			| RequestError::SeveralOperations
			| RequestError::UnknownOperation {
				..
			} => None,
			RequestError::MissingVariable {
				pos,
				..
			}
			| RequestError::WrongVariable {
				pos,
				..
			}
			| RequestError::TooManyLevels {
				pos,
				..
			} => Some(*pos),
		}
	}
}

#[derive(Debug)]
pub struct Runnable<'a> {
	checked: &'a Checked<'a>,
	operation: &'a OperationDefinition,
	variables: HashMap<String, InputValue>,
	fragments: HashMap<&'a str, &'a FragmentDefinition>,
}

impl<'a> Runnable<'a> {
	pub fn new(
		checked: &'a Checked<'a>,
		operation: Option<&str>,
		variables: &HashMap<String, InputValue>,
	) -> Result<Self, RequestError> {
		let mut query = Self {
			checked,
			operation: choose_operation(checked, operation)?,
			variables: HashMap::new(),
			fragments: checked
				.document()
				.definitions
				.iter()
				.filter_map(|definition| match definition {
					Definition::Fragment(fragment) => {
						Some((fragment.node.name.node.0.as_str(), &fragment.node))
					}
					_ => None,
				})
				.collect(),
		};
		for definition in &query.operation.variable_definitions {
			let name = &definition.node.name.node.0;
			if let Some(value) = query.variable(definition, variables.get(name))? {
				query.variables.insert(name.clone(), value);
			}
		}
		Ok(query)
	}

	pub fn schema(&self) -> &'a Schema {
		self.checked.schema()
	}

	pub fn operation(&self) -> &'a OperationDefinition {
		self.operation
	}

	pub(crate) fn document(&self) -> &'a Document {
		self.checked.document()
	}

	pub(crate) fn fragment(&self, name: &str) -> &'a FragmentDefinition {
		self.fragments[name]
	}

	fn variable(
		&self,
		definition: &Positioned<VariableDefinition>,
		given: Option<&InputValue>,
	) -> Result<Option<InputValue>, RequestError> {
		let ty = &definition.node.ty.node;
		let name = &definition.node.name.node.0;
		let pos = definition.pos;
		let required = !TypeAt::new(ty).is_nullable();
		match given {
			None => match definition.node.value_by_default {
				Some(value) => coerce_default(self, ty, value).map(Some).map_err(|error| {
					RequestError::WrongVariable {
						name: name.clone(),
						expected: error.expected,
						pos: error.pos,
					}
				}),
				None if required => Err(RequestError::MissingVariable {
					name: name.clone(),
					pos,
				}),
				None => Ok(None),
			},
			Some(InputValue::Null) if required => Err(RequestError::MissingVariable {
				name: name.clone(),
				pos,
			}),
			Some(value) if nests_too_deep(value) => Err(RequestError::TooManyLevels {
				max: LEVELS_MAX,
				pos,
			}),
			Some(value) => coerce_variable(self.schema(), ty, value, 1).map(Some).map_err(|expected| {
				RequestError::WrongVariable {
					name: name.clone(),
					expected,
					pos,
				}
			}),
		}
	}
}

fn choose_operation<'a>(checked: &Checked<'a>, name: Option<&str>) -> Result<&'a OperationDefinition, RequestError> {
	let mut operations = checked.document().definitions.iter().filter_map(|definition| match definition {
		Definition::Operation(operation) => Some(&operation.node),
		_ => None,
	});
	match name {
		Some(name) => {
			let own = |operation: &&OperationDefinition| {
				operation.name.as_ref().is_some_and(|own| own.node.0 == name)
			};
			operations.find(own).ok_or_else(|| RequestError::UnknownOperation {
				name: name.to_string(),
			})
		}
		None => match (operations.next(), operations.next()) {
			(None, _) => Err(RequestError::NoOperation),
			(Some(only), None) => Ok(only),
			(Some(_), Some(_)) => Err(RequestError::SeveralOperations),
		},
	}
}

fn nests_too_deep(value: &InputValue) -> bool {
	let mut waiting = vec![(value, 0)];
	while let Some((value, levels)) = waiting.pop() {
		match value {
			InputValue::List(items) => waiting.extend(items.iter().map(|item| (item, levels))),
			InputValue::Object(_) if levels == LEVELS_MAX => return true,
			InputValue::Object(fields) => {
				waiting.extend(fields.iter().map(|(_, value)| (value, levels + 1)))
			}
			_ => {}
		}
	}
	false
}
