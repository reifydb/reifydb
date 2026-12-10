// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_rql_frontend::ast::ast::column::AstType;
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	value::{constraint::TypeConstraint, value_type::ValueType},
};

use crate::{
	convert_data_type_with_constraints,
	plan::{
		logical,
		physical::{Compiler, CreateDictionaryNode, PhysicalPlan},
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_create_dictionary(
		&mut self,
		rx: &mut Transaction<'_>,
		create: logical::create::node::CreateDictionaryNode<'_>,
	) -> Result<PhysicalPlan<'bump>, ValueError> {
		let ns_segments: Vec<&str> = create.dictionary.namespace.iter().map(|n| n.text()).collect();
		let Some(namespace) = self.catalog.find_namespace_by_segments(rx, &ns_segments)? else {
			let ns_fragment = if let Some(n) = create.dictionary.namespace.first() {
				let interned = self.interner.intern_fragment(n);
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
				fragment: self.interner.intern_fragment(create.value_type.name_fragment()),
			}
			.into());
		}
		let id_type = self.dictionary_type(&create, &create.id_type)?;
		if id_type.is_optional() {
			return Err(CatalogError::DictionaryIdTypeOptional {
				dictionary: create.dictionary.name.text().to_string(),
				fragment: self.interner.intern_fragment(create.id_type.name_fragment()),
			}
			.into());
		}

		Ok(PhysicalPlan::CreateDictionary(CreateDictionaryNode {
			namespace,
			dictionary: self.interner.intern_fragment(&create.dictionary.name),
			if_not_exists: create.if_not_exists,
			value_type: value_type.get_type(),
			id_type: id_type.get_type(),
		}))
	}

	fn dictionary_type(
		&mut self,
		create: &logical::create::node::CreateDictionaryNode<'_>,
		ast_type: &AstType<'_>,
	) -> Result<TypeConstraint, ValueError> {
		let constraint = convert_data_type_with_constraints(ast_type)?;
		let ty = constraint.get_type();
		if matches!(ty, ValueType::Digest { .. }) {
			return Err(CatalogError::DictionaryTypeUnsupported {
				dictionary: create.dictionary.name.text().to_string(),
				ty,
				fragment: self.interner.intern_fragment(ast_type.name_fragment()),
			}
			.into());
		}
		Ok(constraint)
	}
}
