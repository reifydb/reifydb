// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::{
	catalog::{
		ringbuffer::RingBufferColumnToCreate, series::SeriesColumnToCreate, sumtype::SumTypeToCreate,
		table::TableColumnToCreate, view::ViewColumnToCreate,
	},
	error::{CatalogError, kind::CatalogObjectKind},
};
use reifydb_model::interface::catalog::sumtype::{Field, SumTypeKind, Variant};
use reifydb_rql_evaluate::stack::Variable;
use reifydb_rql_plan::nodes::create::{CreateSumTypeNode, CreateSumTypeVariant};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{
		Value,
		constraint::{Constraint, TypeConstraint},
	},
};

use crate::vm::{instruction::result::result_rows, services::Services};

pub(crate) trait SumTypeExpandable: Sized {
	fn name(&self) -> &Fragment;
	fn fragment(&self) -> &Fragment;
	fn constraint(&self) -> &TypeConstraint;
	fn expanded(name: String, fragment: Fragment, constraint: TypeConstraint) -> Self;
}

impl SumTypeExpandable for TableColumnToCreate {
	fn name(&self) -> &Fragment {
		&self.name
	}

	fn fragment(&self) -> &Fragment {
		&self.fragment
	}

	fn constraint(&self) -> &TypeConstraint {
		&self.constraint
	}

	fn expanded(name: String, fragment: Fragment, constraint: TypeConstraint) -> Self {
		Self {
			name: Fragment::internal(name),
			fragment,
			constraint,
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		}
	}
}

impl SumTypeExpandable for RingBufferColumnToCreate {
	fn name(&self) -> &Fragment {
		&self.name
	}

	fn fragment(&self) -> &Fragment {
		&self.fragment
	}

	fn constraint(&self) -> &TypeConstraint {
		&self.constraint
	}

	fn expanded(name: String, fragment: Fragment, constraint: TypeConstraint) -> Self {
		Self {
			name: Fragment::internal(name),
			fragment,
			constraint,
			properties: vec![],
			auto_increment: false,
			dictionary_id: None,
		}
	}
}

impl SumTypeExpandable for SeriesColumnToCreate {
	fn name(&self) -> &Fragment {
		&self.name
	}

	fn fragment(&self) -> &Fragment {
		&self.fragment
	}

	fn constraint(&self) -> &TypeConstraint {
		&self.constraint
	}

	fn expanded(name: String, fragment: Fragment, constraint: TypeConstraint) -> Self {
		Self {
			name: Fragment::internal(name),
			fragment,
			constraint,
			properties: vec![],
			dictionary_id: None,
		}
	}
}

impl SumTypeExpandable for ViewColumnToCreate {
	fn name(&self) -> &Fragment {
		&self.name
	}

	fn fragment(&self) -> &Fragment {
		&self.fragment
	}

	fn constraint(&self) -> &TypeConstraint {
		&self.constraint
	}

	fn expanded(name: String, fragment: Fragment, constraint: TypeConstraint) -> Self {
		Self {
			name: Fragment::internal(name),
			fragment,
			constraint,
			dictionary_id: None,
		}
	}
}

pub(crate) fn expand_sumtype_columns<C: SumTypeExpandable>(
	services: &Services,
	txn: &mut AdminTransaction,
	columns: Vec<C>,
) -> Result<Vec<C>, ValueError> {
	let mut expanded = Vec::with_capacity(columns.len());

	for col in columns {
		match col.constraint().constraint() {
			Some(Constraint::SumType(id)) => {
				let def = services.catalog.get_sumtype(&mut Transaction::Admin(&mut *txn), *id)?;
				let col_name = col.name().text();

				expanded.push(C::expanded(
					format!("{col_name}_tag"),
					col.fragment().clone(),
					TypeConstraint::with_constraint(
						col.constraint().get_type(),
						Constraint::SumType(*id),
					)
					.optional_if(col.constraint().is_optional()),
				));

				for variant in &def.variants {
					for field in &variant.fields {
						expanded.push(C::expanded(
							format!("{col_name}_{}_{}", variant.name, field.name),
							col.fragment().clone(),
							TypeConstraint::optional_of(field.field_type.get_type()),
						));
					}
				}
			}
			_ => {
				expanded.push(col);
			}
		}
	}

	Ok(expanded)
}

pub(crate) fn number_variants(
	kind: CatalogObjectKind,
	name: &Fragment,
	variants: &[CreateSumTypeVariant],
) -> Result<Vec<Variant>, ValueError> {
	let mut numbered = Vec::with_capacity(variants.len());
	for (position, variant) in variants.iter().enumerate() {
		let Ok(tag) = u8::try_from(position) else {
			return Err(CatalogError::InvalidDefinition {
				kind,
				name: name.text().to_string(),
				field: "variants",
				reason: format!("must be at most 256, got {}", variants.len()),
				fragment: name.clone(),
			}
			.into());
		};
		let fields = variant
			.columns
			.iter()
			.map(|column| Field {
				name: column.name.to_lowercase(),
				field_type: column.column_type.clone(),
			})
			.collect();
		numbered.push(Variant {
			tag,
			name: variant.name.to_lowercase(),
			fields,
		});
	}
	Ok(numbered)
}

pub(crate) fn create_sumtype(
	services: &Services,
	txn: &mut AdminTransaction,
	plan: CreateSumTypeNode,
) -> Result<Variable, ValueError> {
	if let Some(existing) = services.catalog.find_sumtype_by_name(
		&mut Transaction::Admin(&mut *txn),
		plan.namespace.id(),
		plan.name.text(),
	)? && plan.if_not_exists
	{
		return result_rows(
			&["id", "namespace", "enum", "created"],
			vec![vec![
				Value::Uint64(existing.id.0),
				Value::Utf8(plan.namespace.name().to_string()),
				Value::Utf8(plan.name.text().to_string()),
				Value::Bool(false),
			]],
		);
	}

	let variants = number_variants(CatalogObjectKind::Enum, &plan.name, &plan.variants)?;

	let result = services.catalog.create_sumtype(
		txn,
		SumTypeToCreate {
			name: plan.name.clone(),
			namespace: plan.namespace.id(),
			variants,
			kind: SumTypeKind::Enum,
		},
	)?;

	result_rows(
		&["id", "namespace", "enum", "created"],
		vec![vec![
			Value::Uint64(result.id.0),
			Value::Utf8(plan.namespace.name().to_string()),
			Value::Utf8(plan.name.text().to_string()),
			Value::Bool(true),
		]],
	)
}
