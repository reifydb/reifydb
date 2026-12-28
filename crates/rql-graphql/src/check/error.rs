// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error::Error,
	fmt::{self, Display, Formatter},
};

use crate::document::{executable::OperationType, position::Pos};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckErrors(pub Vec<CheckError>);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CheckError {
	pub fault: Fault,
	pub at: Pos,
	pub positions: Vec<Pos>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Fault {
	NotExecutable {
		syntax: &'static str,
	},
	UnsupportedOperation {
		operation: OperationType,
	},
	RepeatedOperation {
		name: String,
	},
	UnnamedOperation,
	SeveralSubscriptionFields,
	SeveralSubscribedObjects,
	UnknownField {
		field: String,
	},
	AmbiguousField {
		field: String,
	},
	RepeatedKey {
		key: String,
	},
	TooManySteps,
	MissingSelection {
		field: String,
	},
	NeedlessSelection {
		field: String,
	},
	UnknownArgument {
		argument: String,
	},
	RepeatedArgument {
		argument: String,
	},
	MissingArgument {
		argument: String,
	},
	RepeatedFragment {
		fragment: String,
	},
	UnknownType {
		name: String,
	},
	FragmentOnLeaf {
		name: String,
	},
	UnusedFragment {
		fragment: String,
	},
	UnknownFragment {
		fragment: String,
	},
	FragmentCycle {
		fragment: String,
	},
	ImpossibleFragment {
		on: String,
		parent: String,
	},
	WrongValue {
		expected: String,
	},
	UnknownInputField {
		field: String,
	},
	RepeatedInputField {
		field: String,
	},
	MissingInputField {
		field: String,
	},
	UnknownDirective {
		directive: String,
	},
	MisplacedDirective {
		directive: String,
	},
	RepeatedDirective {
		directive: String,
	},
	RepeatedVariable {
		variable: String,
	},
	NotAnInputType {
		variable: String,
		ty: String,
	},
	UnknownVariable {
		variable: String,
	},
	UnusedVariable {
		variable: String,
	},
	WrongVariableType {
		variable: String,
		ty: String,
		expected: String,
	},
}

impl Error for CheckErrors {}

impl Display for CheckErrors {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		for (index, error) in self.0.iter().enumerate() {
			if index > 0 {
				writeln!(f)?;
			}
			write!(f, "{error}")?;
		}
		Ok(())
	}
}

impl Display for CheckError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		let at = self.at;
		match &self.fault {
			Fault::NotExecutable {
				syntax,
			} => write!(f, "{syntax} at {at} is not supported"),
			Fault::UnsupportedOperation {
				operation,
			} => match operation {
				OperationType::Query => write!(f, "query at {at} is not supported"),
				OperationType::Mutation => write!(f, "mutation at {at} is not supported"),
				OperationType::Subscription => write!(f, "subscription at {at} is not supported"),
			},
			Fault::RepeatedOperation {
				name,
			} => write!(f, "the operation '{name}' at {at} exists more than once"),
			Fault::UnnamedOperation => {
				write!(f, "the operation at {at} needs a name, because it is not the only one")
			}
			Fault::SeveralSubscriptionFields => {
				write!(f, "the subscription at {at} must have exactly one top field")
			}
			Fault::SeveralSubscribedObjects => {
				write!(f, "the subscription at {at} must read exactly one table or view")
			}
			Fault::UnknownField {
				field,
			}
			| Fault::UnknownInputField {
				field,
			} => write!(f, "unknown field '{field}' at {at}"),
			Fault::AmbiguousField {
				field,
			} => write!(f, "'{field}' at {at} is both a table or view and a namespace"),
			Fault::RepeatedKey {
				key,
			} => write!(f, "the answer already has a field '{key}', the second one is at {at}"),
			Fault::TooManySteps => {
				write!(f, "the operation at {at} repeats its fields in too many ways to check")
			}
			Fault::MissingSelection {
				field,
			} => write!(f, "field '{field}' at {at} needs a selection of fields"),
			Fault::NeedlessSelection {
				field,
			} => write!(f, "field '{field}' has no fields to select at {at}"),
			Fault::UnknownArgument {
				argument,
			} => write!(f, "unknown argument '{argument}' at {at}"),
			Fault::RepeatedArgument {
				argument,
			} => write!(f, "expected the argument '{argument}' only once at {at}"),
			Fault::MissingArgument {
				argument,
			} => write!(f, "the argument '{argument}' is missing at {at}"),
			Fault::RepeatedFragment {
				fragment,
			} => write!(f, "the fragment '{fragment}' at {at} exists more than once"),
			Fault::UnknownType {
				name,
			} => write!(f, "unknown type '{name}' at {at}"),
			Fault::FragmentOnLeaf {
				name,
			} => write!(f, "a fragment cannot be on '{name}' at {at}, it has no fields"),
			Fault::UnusedFragment {
				fragment,
			} => write!(f, "the fragment '{fragment}' at {at} is never used"),
			Fault::UnknownFragment {
				fragment,
			} => write!(f, "unknown fragment '{fragment}' at {at}"),
			Fault::FragmentCycle {
				fragment,
			} => write!(f, "the fragment '{fragment}' at {at} contains itself"),
			Fault::ImpossibleFragment {
				on,
				parent,
			} => write!(f, "a fragment on '{on}' at {at} never matches '{parent}'"),
			Fault::WrongValue {
				expected,
			} => write!(f, "expected {expected} at {at}"),
			Fault::RepeatedInputField {
				field,
			} => write!(f, "expected the field '{field}' only once at {at}"),
			Fault::MissingInputField {
				field,
			} => write!(f, "the field '{field}' is missing at {at}"),
			Fault::UnknownDirective {
				directive,
			} => write!(f, "unknown directive '@{directive}' at {at}"),
			Fault::MisplacedDirective {
				directive,
			} => write!(f, "the directive '@{directive}' is not allowed at {at}"),
			Fault::RepeatedDirective {
				directive,
			} => write!(f, "expected the directive '@{directive}' only once at {at}"),
			Fault::RepeatedVariable {
				variable,
			} => write!(f, "the variable '${variable}' at {at} exists more than once"),
			Fault::NotAnInputType {
				variable,
				ty,
			} => write!(f, "the variable '${variable}' cannot have the type '{ty}' at {at}"),
			Fault::UnknownVariable {
				variable,
			} => write!(f, "unknown variable '${variable}' at {at}"),
			Fault::UnusedVariable {
				variable,
			} => write!(f, "the variable '${variable}' at {at} is never used"),
			Fault::WrongVariableType {
				variable,
				ty,
				expected,
			} => write!(f, "the variable '${variable}' has the type '{ty}', expected '{expected}' at {at}"),
		}
	}
}
