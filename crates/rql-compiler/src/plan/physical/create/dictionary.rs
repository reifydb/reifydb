// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_rql_expression_compile::convert::convert_data_type_with_constraints;
use reifydb_rql_plan::{logical, physical::PhysicalPlan};
use reifydb_rql_syntax::ast::ast::column::AstType;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::scalar::ScalarType},
};

use crate::plan::physical::{Compiler, CreateDictionaryNode};

impl Compiler {
	pub(crate) fn compile_create_dictionary(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::create::CreateDictionaryNode,
	) -> Result<PhysicalPlan, ValueError> {
		let ns_segments: Vec<&str> = create.dictionary.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = if let Some(n) = create.dictionary.namespace.first() {
				let interned = n.to_owned();
				interned.with_text(ns_segments.join("::"))
			} else {
				Fragment::internal("default")
			};
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Namespace,
				namespace: ns_segments.join("::"),
				name: String::new(),
				fragment: ns_fragment,
			}
			.into());
		};

		let value_type = self.dictionary_type(&create, &create.value_type)?;
		if value_type.is_optional() {
			return Err(CatalogError::DictionaryValueTypeOptional {
				dictionary: create.dictionary.name.text().to_string(),
				fragment: create.value_type.name_fragment().to_owned(),
			}
			.into());
		}
		let id_type = self.dictionary_type(&create, &create.id_type)?;
		if id_type.is_optional() {
			return Err(CatalogError::DictionaryIdTypeOptional {
				dictionary: create.dictionary.name.text().to_string(),
				fragment: create.id_type.name_fragment().to_owned(),
			}
			.into());
		}
		let id_type = id_type.get_type();
		if !id_type.is_unsigned_integer() {
			return Err(CatalogError::DictionaryIdTypeUnsupported {
				dictionary: create.dictionary.name.text().to_string(),
				ty: id_type,
				fragment: create.id_type.name_fragment().to_owned(),
			}
			.into());
		}

		Ok(PhysicalPlan::CreateDictionary(CreateDictionaryNode {
			namespace,
			dictionary: create.dictionary.name.to_owned(),
			if_not_exists: create.if_not_exists,
			value_type: value_type.get_type(),
			id_type,
		}))
	}

	fn dictionary_type(
		&mut self,
		create: &logical::create::CreateDictionaryNode,
		ast_type: &AstType,
	) -> Result<TypeConstraint, ValueError> {
		let constraint = convert_data_type_with_constraints(ast_type)?;
		let ty = constraint.get_type();
		if ScalarType::try_from(&ty).is_err() {
			return Err(CatalogError::DictionaryTypeUnsupported {
				dictionary: create.dictionary.name.text().to_string(),
				ty,
				fragment: ast_type.name_fragment().to_owned(),
			}
			.into());
		}
		Ok(constraint)
	}
}
