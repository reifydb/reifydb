// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::value_type::ValueType;

use crate::{
	describe::{
		error::{DescribeError, DescribeFault},
		expression::ExpressionPlace,
		model::{OperationKind, Policy, PolicyOperation},
		name::object_name,
		read::{
			reader::{ReadField, Reader},
			settings::Settings,
		},
	},
	document::{position::Positioned, service::TypeDefinition},
};

impl<'a> Reader<'a> {
	pub(crate) fn policy(&self, definition: &'a Positioned<TypeDefinition>) -> Result<Policy, DescribeError> {
		let ty = &definition.node;
		self.refuse_implements(ty)?;
		let settings = self.policy_settings(ty)?;
		let on = self.policy_targets(&settings)?;
		let name = object_name(&ty.name.node.0).map_err(|fault| self.source.error(fault, ty.name.pos))?;
		let mut operations = Vec::new();
		for field in self.fields(ty)? {
			operations.push(self.operation(field, &on)?);
		}
		Ok(Policy {
			name,
			pos: definition.pos,
			on_types: on.iter().map(|target| target.name.node.0.clone()).collect(),
			operations,
		})
	}

	fn policy_settings(&self, ty: &'a TypeDefinition) -> Result<Settings<'a>, DescribeError> {
		let mut policy = None;
		for directive in &ty.directives {
			if directive.node.name.node.0 != "policy" {
				return Err(self.source.stray(directive));
			}
			if policy.replace(directive).is_some() {
				return Err(self.source.repeated_annotation(directive));
			}
		}
		let policy = policy.expect("only a type with this annotation is read as a policy");
		Settings::of(self.source, policy, &["on"])
	}

	fn policy_targets(&self, settings: &Settings<'a>) -> Result<Vec<&'a TypeDefinition>, DescribeError> {
		let value = settings.required("on", settings.values.get("on"))?;
		let targets = settings.texts("on")?;
		if targets.is_empty() {
			return Err(settings.wrong("on", "at least one type", value.pos));
		}
		targets.into_iter().map(|target| self.target(target)).collect()
	}

	fn operation(&self, field: ReadField<'a>, on: &[&'a TypeDefinition]) -> Result<PolicyOperation, DescribeError> {
		let name = field.column.name;
		let kind = match name.as_str() {
			"from" => Some(OperationKind::From),
			"insert" => Some(OperationKind::Insert),
			"update" => Some(OperationKind::Update),
			"delete" => Some(OperationKind::Delete),
			_ => None,
		};
		let unknown = |target: &TypeDefinition| {
			let fault = DescribeFault::UnknownOperation {
				operation: name.clone(),
				object: target.name.node.0.clone(),
			};
			self.source.error(fault, field.at)
		};
		let kind = kind.ok_or_else(|| unknown(on[0]))?;
		if kind != OperationKind::From
			&& let Some(view) = on.iter().find(|target| is_view(target))
		{
			return Err(unknown(view));
		}
		if field.column.ty != ValueType::Bool || !field.column.required {
			let fault = DescribeFault::WrongSetting {
				setting: name,
				expected: "the type Boolean!".to_string(),
			};
			return Err(self.source.error(fault, field.at));
		}
		let calculation = field.calculation.ok_or_else(|| {
			self.source.error(
				DescribeFault::MissingExpression {
					field: name.clone(),
				},
				field.at,
			)
		})?;
		Ok(PolicyOperation {
			kind,
			condition: match calculation.word {
				None => self.calculation(calculation.directive, ExpressionPlace::Policy)?,
				Some(_) => return Err(self.source.stray(calculation.directive)),
			},
		})
	}
}

fn is_view(ty: &TypeDefinition) -> bool {
	ty.directives.iter().any(|directive| directive.node.name.node.0 == "from")
}
