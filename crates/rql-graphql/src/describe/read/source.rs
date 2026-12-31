// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::HashMap;

use reifydb_value::value::value_type::ValueType;

use crate::{
	describe::{
		error::{DescribeError, DescribeFault, DescribedDocument},
		read::settings::Settings,
	},
	document::{
		Definition, Directive, Document,
		executable::OperationType,
		position::{Pos, Positioned},
		service::{TypeDefinition, TypeKind},
		value::Name,
	},
};

const ANNOTATIONS: [&str; 18] = [
	"table",
	"series",
	"ringbuffer",
	"from",
	"window",
	"aggregate",
	"expr",
	"policy",
	"alias",
	"first",
	"last",
	"min",
	"max",
	"sum",
	"count",
	"windowStart",
	"windowEnd",
	"windowDuration",
];

#[derive(Clone, Copy)]
pub(crate) struct Source<'a> {
	pub(crate) document: &'a Document,
	described: DescribedDocument,
}

impl<'a> Source<'a> {
	pub(crate) fn new(document: &'a Document, described: DescribedDocument) -> Self {
		Self {
			document,
			described,
		}
	}

	pub(crate) fn error(self, fault: DescribeFault, at: Pos) -> DescribeError {
		DescribeError {
			fault,
			document: self.described,
			at,
		}
	}

	pub(crate) fn repeated_type(self, name: &Positioned<Name>) -> DescribeError {
		self.error(
			DescribeFault::RepeatedType {
				name: name.node.0.clone(),
			},
			name.pos,
		)
	}

	pub(crate) fn unsupported(self, syntax: &str, at: Pos) -> DescribeError {
		self.error(
			DescribeFault::Unsupported {
				syntax: syntax.to_string(),
			},
			at,
		)
	}

	pub(crate) fn scalars(self) -> Result<Vec<&'a TypeDefinition>, DescribeError> {
		let mut scalars = Vec::new();
		for definition in &self.document.definitions {
			match definition {
				Definition::Type(ty) if ty.node.kind == TypeKind::Scalar && !ty.node.extend => {
					scalars.push(&ty.node)
				}
				_ if self.described == DescribedDocument::File => {}
				_ => {
					let (syntax, at) = syntax_of(definition);
					return Err(self.unsupported(syntax, at));
				}
			}
		}
		Ok(scalars)
	}

	pub(crate) fn types(self) -> Result<Vec<&'a Positioned<TypeDefinition>>, DescribeError> {
		let mut types = Vec::new();
		for definition in &self.document.definitions {
			match definition {
				Definition::Type(ty) if !ty.node.extend => match &ty.node.kind {
					TypeKind::Scalar => {}
					TypeKind::Object {
						..
					} => types.push(ty),
					_ => return Err(self.unsupported(syntax_of(definition).0, ty.pos)),
				},
				_ => {
					let (syntax, at) = syntax_of(definition);
					return Err(self.unsupported(syntax, at));
				}
			}
		}
		Ok(types)
	}

	pub(crate) fn alias(
		self,
		ty: &'a TypeDefinition,
		own: &HashMap<String, ValueType>,
	) -> Result<(&'a str, ValueType), DescribeError> {
		let missing = || DescribeFault::MissingSetting {
			annotation: "alias".to_string(),
			setting: "of".to_string(),
		};
		let mut alias = None;
		for directive in &ty.directives {
			match directive.node.name.node.0.as_str() {
				"alias" if alias.is_none() => alias = Some(directive),
				"alias" => return Err(self.repeated_annotation(directive)),
				_ => return Err(self.stray(directive)),
			}
		}
		let alias = alias.ok_or_else(|| self.error(missing(), ty.name.pos))?;
		let (target, at) = Settings::of(self, alias, &["of"])?.required_text("of")?;
		let value = own.get(target).ok_or_else(|| {
			self.error(
				DescribeFault::UnknownType {
					name: target.to_string(),
				},
				at,
			)
		})?;
		Ok((&ty.name.node.0, value.clone()))
	}

	pub(crate) fn repeated_annotation(self, directive: &Positioned<Directive>) -> DescribeError {
		let annotation = directive.node.name.node.0.clone();
		self.error(
			DescribeFault::RepeatedAnnotation {
				annotation,
			},
			directive.pos,
		)
	}

	pub(crate) fn stray(self, directive: &Positioned<Directive>) -> DescribeError {
		let annotation = directive.node.name.node.0.clone();
		let fault = match ANNOTATIONS.contains(&annotation.as_str()) {
			true => DescribeFault::MisplacedAnnotation {
				annotation,
			},
			false => DescribeFault::UnknownAnnotation {
				annotation,
			},
		};
		self.error(fault, directive.pos)
	}
}

fn syntax_of(definition: &Definition) -> (&'static str, Pos) {
	match definition {
		Definition::Operation(operation) => {
			let syntax = match operation.node.ty {
				OperationType::Query => "query",
				OperationType::Mutation => "mutation",
				OperationType::Subscription => "subscription",
			};
			(syntax, operation.pos)
		}
		Definition::Fragment(fragment) => ("fragment", fragment.pos),
		Definition::Schema(schema) => ("schema", schema.pos),
		Definition::Directive(directive) => ("directive", directive.pos),
		Definition::Type(ty) if ty.node.extend => ("extend", ty.pos),
		Definition::Type(ty) => {
			let syntax = match ty.node.kind {
				TypeKind::Scalar => "scalar",
				TypeKind::Object {
					..
				} => "type",
				TypeKind::Interface {
					..
				} => "interface",
				TypeKind::Union {
					..
				} => "union",
				TypeKind::Enum {
					..
				} => "enum",
				TypeKind::InputObject {
					..
				} => "input",
			};
			(syntax, ty.pos)
		}
	}
}
