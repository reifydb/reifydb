// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog::error::{CatalogError, CatalogObjectKind};
use reifydb_core::interface::catalog::{dictionary::Dictionary, property::ColumnPropertyKind};
use reifydb_rql_frontend::ast::{
	ast::column::{AstColumnProperty, AstColumnToCreate},
	identifier::MaybeQualifiedDictionaryIdentifier,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{
	error::{AstErrorKind, TypeError, ValueError},
	fragment::Fragment,
	value::{
		constraint::{Constraint, TypeConstraint},
		dictionary::DictionaryId,
	},
};

use crate::plan::logical::{
	Compiler,
	create::{column_saturation_property, reject_column_default, reject_dictionary_on_decimal},
};

#[derive(Debug, Clone, Copy)]
pub(crate) enum ColumnOwner {
	Table,
	RingBuffer,
	Queue,
	Series,
	View,
}

pub(crate) struct ColumnSettings {
	pub constraint: TypeConstraint,
	pub dictionary_id: Option<DictionaryId>,
	pub properties: Vec<ColumnPropertyKind>,
	pub auto_increment: bool,
}

impl<'bump> Compiler<'bump> {
	pub(crate) fn column_settings(
		&self,
		tx: &mut Transaction<'_>,
		column: &AstColumnToCreate<'bump>,
		constraint: TypeConstraint,
		home: &[&str],
		owner: ColumnOwner,
	) -> Result<ColumnSettings, ValueError> {
		let mut settings = ColumnSettings {
			constraint,
			dictionary_id: None,
			properties: vec![],
			auto_increment: false,
		};
		for property in &column.properties {
			match (owner, property) {
				(_, AstColumnProperty::Dictionary(identifier)) => {
					let dictionary = self.find_column_dictionary(tx, identifier, home)?;
					let name = column.name.to_owned();
					settings.constraint = bind_dictionary(name, &settings.constraint, &dictionary)?;
					settings.dictionary_id = Some(dictionary.id);
				}
				(ColumnOwner::View, _) => return Err(setting_on_view(column.name.to_owned())),
				(ColumnOwner::Series, AstColumnProperty::AutoIncrement) => {
					return Err(auto_increment_on_series(column.name.to_owned()));
				}
				(_, AstColumnProperty::AutoIncrement) => settings.auto_increment = true,
				(_, AstColumnProperty::Saturation(value)) => {
					settings.properties.push(column_saturation_property(value)?)
				}
				(_, AstColumnProperty::Default(value)) => return Err(reject_column_default(value)),
			}
		}
		Ok(settings)
	}

	fn find_column_dictionary(
		&self,
		tx: &mut Transaction<'_>,
		identifier: &MaybeQualifiedDictionaryIdentifier<'bump>,
		home: &[&str],
	) -> Result<Dictionary, ValueError> {
		let path: Vec<&str> = if identifier.namespace.is_empty() {
			home.to_vec()
		} else {
			identifier.namespace.iter().map(|segment| segment.text()).collect()
		};
		let Some(namespace) = self.catalog.find_namespace_by_segments(tx, &path)? else {
			return Err(namespace_not_found(identifier, &path));
		};
		let name = identifier.name.text();
		let Some(dictionary) = self.catalog.find_dictionary_by_name(tx, namespace.id(), name)? else {
			return Err(CatalogError::NotFound {
				kind: CatalogObjectKind::Dictionary,
				namespace: path.join("::"),
				name: name.to_string(),
				fragment: identifier.name.to_owned(),
			}
			.into());
		};
		Ok(dictionary)
	}
}

fn namespace_not_found(identifier: &MaybeQualifiedDictionaryIdentifier<'_>, path: &[&str]) -> ValueError {
	let namespace = path.join("::");
	let fragment = match identifier.namespace.first() {
		Some(segment) => segment.to_owned().with_text(&namespace),
		None => Fragment::internal(&namespace),
	};
	CatalogError::NotFound {
		kind: CatalogObjectKind::Namespace,
		namespace,
		name: String::new(),
		fragment,
	}
	.into()
}

fn bind_dictionary(
	column: Fragment,
	constraint: &TypeConstraint,
	dictionary: &Dictionary,
) -> Result<TypeConstraint, ValueError> {
	let column_type = constraint.get_type();
	reject_dictionary_on_decimal(column.text(), &column_type, column.clone())?;
	if column_type != dictionary.value_type {
		return Err(CatalogError::DictionaryTypeMismatch {
			column: column.text().to_string(),
			column_type,
			dictionary: dictionary.name.clone(),
			dictionary_value_type: dictionary.value_type.clone(),
			fragment: column,
		}
		.into());
	}
	let bound = Constraint::Dictionary(dictionary.id, dictionary.id_type.clone());
	Ok(TypeConstraint::with_constraint(column_type, bound).optional_if(constraint.is_optional()))
}

fn auto_increment_on_series(column: Fragment) -> ValueError {
	TypeError::Ast {
		kind: AstErrorKind::UnexpectedToken {
			expected: "a series column without auto_increment".to_string(),
		},
		message: "auto_increment is not supported on series columns".to_string(),
		fragment: column,
	}
	.into()
}

fn setting_on_view(column: Fragment) -> ValueError {
	TypeError::Ast {
		kind: AstErrorKind::InvalidColumnProperty,
		message: "only a dictionary is supported on view columns".to_string(),
		fragment: column,
	}
	.into()
}
