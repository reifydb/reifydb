// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error::Error,
	fmt::{self, Display, Formatter},
};

use crate::{QueryFault, document::position::Pos};

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DescribeError {
	pub fault: DescribeFault,
	pub document: DescribedDocument,
	pub at: Pos,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DescribedDocument {
	File,
	Types,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DescribeFault {
	WrongNamespace {
		namespace: String,
	},
	Unsupported {
		syntax: String,
	},
	UnknownAnnotation {
		annotation: String,
	},
	RepeatedAnnotation {
		annotation: String,
	},
	MisplacedAnnotation {
		annotation: String,
	},
	UnknownSetting {
		annotation: String,
		setting: String,
	},
	RepeatedSetting {
		annotation: String,
		setting: String,
	},
	MissingSetting {
		annotation: String,
		setting: String,
	},
	WrongSetting {
		setting: String,
		expected: String,
	},
	MissingStorage {
		name: String,
	},
	SeveralStorages {
		name: String,
	},
	WindowKinds {
		given: usize,
	},
	UnclearName {
		name: String,
	},
	RepeatedType {
		name: String,
	},
	RepeatedObject {
		object: String,
	},
	UnknownType {
		name: String,
	},
	UnknownObject {
		name: String,
	},
	SourceCycle {
		types: Vec<String>,
	},
	RepeatedField {
		field: String,
	},
	UnknownColumn {
		column: String,
		object: String,
	},
	MissingExpression {
		field: String,
	},
	NeedlessExpression {
		field: String,
		annotation: String,
	},
	SeveralCalculations {
		field: String,
	},
	MissingGroup {
		annotation: String,
	},
	MissingWindow {
		annotation: String,
	},
	MissingWindowStart {
		annotation: String,
	},
	SeveralGroups {
		name: String,
	},
	MissingCalculation {
		annotation: String,
	},
	MaybeNone {
		field: String,
		column: String,
		object: String,
	},
	UnknownOperation {
		operation: String,
		object: String,
	},
	WrongExpression {
		message: String,
	},
	ReadsObject,
}

impl DescribeError {
	pub(crate) fn in_file(fault: DescribeFault, at: Pos) -> Self {
		Self {
			fault,
			document: DescribedDocument::File,
			at,
		}
	}

	pub fn faults(&self) -> Vec<QueryFault> {
		vec![QueryFault {
			message: self.to_string(),
			positions: vec![self.at],
		}]
	}
}

impl Error for DescribeError {}

impl Display for DescribeError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		write!(f, "{} at {}", self.fault, self.at)
	}
}

impl Display for DescribeFault {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			DescribeFault::WrongNamespace {
				namespace,
			} => {
				write!(f, "the parent namespace '{namespace}' is not a list of names joined by ::")
			}
			DescribeFault::Unsupported {
				syntax,
			} => write!(f, "{syntax} is not supported"),
			DescribeFault::UnknownAnnotation {
				annotation,
			} => write!(f, "unknown annotation '@{annotation}'"),
			DescribeFault::RepeatedAnnotation {
				annotation,
			} => {
				write!(f, "expected the annotation '@{annotation}' only once")
			}
			DescribeFault::MisplacedAnnotation {
				annotation,
			} => {
				write!(f, "the annotation '@{annotation}' is not allowed")
			}
			DescribeFault::UnknownSetting {
				annotation,
				setting,
			} => {
				write!(f, "'@{annotation}' has no setting '{setting}'")
			}
			DescribeFault::RepeatedSetting {
				annotation,
				setting,
			} => {
				write!(f, "'@{annotation}' takes the setting '{setting}' only once")
			}
			DescribeFault::MissingSetting {
				annotation,
				setting,
			} => {
				write!(f, "'@{annotation}' needs the setting '{setting}'")
			}
			DescribeFault::WrongSetting {
				setting,
				expected,
			} => {
				write!(f, "expected {expected} for '{setting}'")
			}
			DescribeFault::MissingStorage {
				name,
			} => {
				write!(f, "the type '{name}' needs @table, @series, @ringbuffer, @from or @policy")
			}
			DescribeFault::SeveralStorages {
				name,
			} => {
				write!(f, "the type '{name}' can be stored in only one way")
			}
			DescribeFault::WindowKinds {
				given,
			} => {
				write!(f, "expected exactly one of tumbling, sliding, rolling and session, got {given}")
			}
			DescribeFault::UnclearName {
				name,
			} => {
				write!(f, "the type name '{name}' gives no clear object name, it needs 'name:'")
			}
			DescribeFault::RepeatedType {
				name,
			} => write!(f, "the type '{name}' exists more than once"),
			DescribeFault::RepeatedObject {
				object,
			} => {
				write!(f, "the object '{object}' is created more than once")
			}
			DescribeFault::UnknownType {
				name,
			}
			| DescribeFault::UnknownObject {
				name,
			} => {
				write!(f, "unknown type '{name}'")
			}
			DescribeFault::SourceCycle {
				types,
			} => {
				write!(f, "these types read from each other in a circle: {}", types.join(", "))
			}
			DescribeFault::RepeatedField {
				field,
			} => write!(f, "the field '{field}' exists more than once"),
			DescribeFault::UnknownColumn {
				column,
				object,
			} => {
				write!(f, "the type '{object}' has no field '{column}'")
			}
			DescribeFault::MissingExpression {
				field,
			} => write!(f, "the field '{field}' needs @expr"),
			DescribeFault::NeedlessExpression {
				field,
				annotation,
			} => {
				write!(
					f,
					"the field '{field}' is written by the application and takes no @{annotation}"
				)
			}
			DescribeFault::SeveralCalculations {
				field,
			} => write!(f, "the field '{field}' takes only one calculation"),
			DescribeFault::MissingGroup {
				annotation,
			} => {
				write!(f, "'@{annotation}' needs @window or @aggregate on the type")
			}
			DescribeFault::MissingWindow {
				annotation,
			} => write!(f, "'@{annotation}' needs @window on the type"),
			DescribeFault::SeveralGroups {
				name,
			} => {
				write!(f, "the type '{name}' takes only one of @window and @aggregate")
			}
			DescribeFault::MissingCalculation {
				annotation,
			} => {
				write!(f, "'@{annotation}' needs at least one calculated field")
			}
			DescribeFault::MissingWindowStart {
				annotation,
			} => {
				write!(f, "'@{annotation}' needs a tumbling, sliding or session window")
			}
			DescribeFault::MaybeNone {
				field,
				column,
				object,
			} => {
				write!(
					f,
					"the field '{field}' has a '!', but '{column}' of '{object}' has none: remove the '!', or test it with is::some({column})"
				)
			}
			DescribeFault::UnknownOperation {
				operation,
				object,
			} => {
				write!(f, "a policy on '{object}' has no operation '{operation}'")
			}
			DescribeFault::WrongExpression {
				message,
			} => write!(f, "wrong expression: {message}"),
			DescribeFault::ReadsObject => write!(f, "an expression cannot read another object"),
		}
	}
}
