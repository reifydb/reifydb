// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{constraint::encode_constraint_info, typeinfo::encode_type_spec, writer::Writer};
use reifydb_model::{
	interface::catalog::{object::ObjectId, property::ColumnPropertyKind},
	key::{
		catalog::{dictionary::DictionaryKey, object::SumTypeKey},
		column::{ColumnKey, ColumnsKey},
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{
	fragment::Fragment,
	value::{
		blob::Blob,
		constraint::{Constraint, TypeConstraint},
		dictionary::DictionaryId,
		value_type::{ValueType, type_spec::TypeSpec},
	},
};

fn value_type_blob(type_constraint: &TypeConstraint) -> Blob {
	let item = TypeSpec {
		value_type: type_constraint.get_type(),
		optional: type_constraint.is_optional(),
	};
	let mut bytes = Vec::new();
	encode_type_spec(&mut Writer::new(&mut bytes), &item)
		.unwrap_or_else(|error| panic!("column type {item} cannot be encoded: {error}"));
	Blob::from(bytes)
}

fn constraint_blob(type_constraint: &TypeConstraint) -> Blob {
	let mut bytes = Vec::new();
	encode_constraint_info(&mut Writer::new(&mut bytes), type_constraint.constraint().as_ref()).unwrap_or_else(
		|error| panic!("constraint of column type {} cannot be encoded: {error}", type_constraint.get_type()),
	);
	Blob::from(bytes)
}

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::interface::catalog::{
	column::{Column, shown_name},
	id::column::ColumnId,
};
use reifydb_value::error::ValueError;

use crate::{
	CatalogStore,
	store::{
		column::shape::{column, object_column},
		sequence::system::SystemSequence,
	},
};

pub(crate) struct ColumnToCreate {
	pub fragment: Option<Fragment>,
	pub namespace_name: String,
	pub object_name: String, // FIXME refactor to source_name
	pub column: String,
	pub constraint: TypeConstraint,
	pub properties: Vec<ColumnPropertyKind>,
	pub auto_increment: bool,
	pub dictionary_id: Option<DictionaryId>,
}

impl CatalogStore {
	pub(crate) fn add_column(
		txn: &mut AdminTransaction,
		object: impl Into<ObjectId>,
		column_to_create: ColumnToCreate,
	) -> Result<Column, ValueError> {
		let object = object.into();

		Self::reject_existing_column(txn, object, &column_to_create)?;
		Self::create_column(txn, object, column_to_create)
	}

	pub(crate) fn create_column(
		txn: &mut AdminTransaction,
		object: impl Into<ObjectId>,
		mut column_to_create: ColumnToCreate,
	) -> Result<Column, ValueError> {
		let object = object.into();

		Transaction::Admin(&mut *txn).refuse_if_stopped()?;
		column_to_create.constraint = Self::stored_constraint(txn, &column_to_create)?;
		Self::rely_on_column_type(txn, &column_to_create)?;
		if let Some(ty) = Self::invalid_auto_increment_type(&column_to_create) {
			return Err(CatalogError::AutoIncrementInvalidType {
				column: column_to_create.column.clone(),
				ty,
				fragment: column_to_create.fragment.unwrap_or(Fragment::None),
			}
			.into());
		}

		let id = SystemSequence::next_column_id(txn)?;
		Self::store_column_row(txn, id, object, &column_to_create)?;
		Self::store_object_column_row(txn, id, object, &column_to_create)?;

		Self::create_properties_and_build(txn, id, column_to_create)
	}

	pub(crate) fn create_column_with_id(
		txn: &mut AdminTransaction,
		id: ColumnId,
		object: impl Into<ObjectId>,
		mut column_to_create: ColumnToCreate,
	) -> Result<Column, ValueError> {
		let object = object.into();

		column_to_create.constraint = Self::stored_constraint(txn, &column_to_create)?;
		Self::rely_on_column_type(txn, &column_to_create)?;
		Self::store_column_row(txn, id, object, &column_to_create)?;
		Self::store_object_column_row(txn, id, object, &column_to_create)?;

		Self::create_properties_and_build(txn, id, column_to_create)
	}

	fn rely_on_column_type(txn: &mut AdminTransaction, column: &ColumnToCreate) -> Result<(), ValueError> {
		match column.constraint.constraint() {
			Some(Constraint::Dictionary(dictionary, _)) => {
				txn.mark_read(&DictionaryKey::new(*dictionary).into())
			}
			Some(Constraint::SumType(sumtype)) => txn.mark_read(&SumTypeKey::new(*sumtype).into()),
			_ => Ok(()),
		}
	}

	fn stored_constraint(
		txn: &mut AdminTransaction,
		column_to_create: &ColumnToCreate,
	) -> Result<TypeConstraint, ValueError> {
		let Some(dict_id) = column_to_create.dictionary_id else {
			return Ok(column_to_create.constraint.clone());
		};
		if u64::from(dict_id) == 0 {
			return Err(CatalogError::InvalidDefinition {
				kind: CatalogObjectKind::Column,
				name: column_to_create.column.clone(),
				field: "dictionary_id",
				reason: "must not be 0".to_string(),
				fragment: column_to_create.fragment.clone().unwrap_or(Fragment::None),
			}
			.into());
		}
		if matches!(column_to_create.constraint.constraint(), Some(Constraint::Dictionary(..))) {
			return Ok(column_to_create.constraint.clone());
		}
		Ok(match Self::find_dictionary(&mut Transaction::Admin(&mut *txn), dict_id)? {
			Some(dictionary) => TypeConstraint::with_constraint(
				column_to_create.constraint.get_type(),
				Constraint::Dictionary(dict_id, dictionary.id_type),
			)
			.optional_if(column_to_create.constraint.is_optional()),
			None => column_to_create.constraint.clone(),
		})
	}

	#[inline]
	fn reject_existing_column(
		txn: &mut AdminTransaction,
		object: ObjectId,
		column_to_create: &ColumnToCreate,
	) -> Result<(), ValueError> {
		let existing = Self::list_columns(&mut Transaction::Admin(&mut *txn), object)?;
		let name = shown_name(&column_to_create.column, &column_to_create.constraint);
		let is_taken = existing
			.iter()
			.any(|column| column.is_shown_as(name) || column.is_shown_as(&column_to_create.column));
		if is_taken {
			return Err(CatalogError::ColumnAlreadyExists {
				kind: CatalogObjectKind::Table,
				namespace: column_to_create.namespace_name.clone(),
				name: column_to_create.object_name.clone(),
				column: name.to_string(),
				fragment: Fragment::None,
			}
			.into());
		}
		Ok(())
	}

	#[inline]
	fn invalid_auto_increment_type(column_to_create: &ColumnToCreate) -> Option<ValueType> {
		if !column_to_create.auto_increment {
			return None;
		}
		let base_type = column_to_create.constraint.get_type();
		let is_integer_type = matches!(
			base_type,
			ValueType::Int8
				| ValueType::Int16 | ValueType::Int32
				| ValueType::Int64 | ValueType::Int128
				| ValueType::Uint8 | ValueType::Uint16
				| ValueType::Uint32 | ValueType::Uint64
				| ValueType::Uint128
		);
		if is_integer_type {
			None
		} else {
			Some(base_type)
		}
	}

	fn store_column_row(
		txn: &mut AdminTransaction,
		id: ColumnId,
		object: ObjectId,
		column_to_create: &ColumnToCreate,
	) -> Result<(), ValueError> {
		let mut row = column::allocate();
		column::set_id(&mut row, u64::from(id));
		column::set_object(&mut row, u64::from(object));
		column::set_name(&mut row, &column_to_create.column);
		column::set_value_type(&mut row, &value_type_blob(&column_to_create.constraint));
		column::set_auto_increment(&mut row, column_to_create.auto_increment);
		column::set_constraint(&mut row, &constraint_blob(&column_to_create.constraint));

		let dict_id_value = column_to_create.dictionary_id.map(u64::from).unwrap_or(0);
		column::set_dictionary_id(&mut row, dict_id_value);

		txn.set(vec![(ColumnsKey::new(id).into(), row.freeze().into())])
	}

	fn store_object_column_row(
		txn: &mut AdminTransaction,
		id: ColumnId,
		object: ObjectId,
		column_to_create: &ColumnToCreate,
	) -> Result<(), ValueError> {
		let mut row = object_column::allocate();
		object_column::set_id(&mut row, u64::from(id));
		object_column::set_name(&mut row, &column_to_create.column);
		txn.set(vec![(ColumnKey::new(object, id).into(), row.freeze().into())])
	}

	fn create_properties_and_build(
		txn: &mut AdminTransaction,
		id: ColumnId,
		column_to_create: ColumnToCreate,
	) -> Result<Column, ValueError> {
		let properties = column_to_create
			.properties
			.into_iter()
			.map(|property| Self::create_column_property(txn, id, property))
			.collect::<Result<Vec<_>, ValueError>>()?;

		Ok(Column {
			id,
			name: column_to_create.column,
			constraint: column_to_create.constraint,
			properties,
			auto_increment: column_to_create.auto_increment,
			dictionary_id: column_to_create.dictionary_id,
		})
	}
}

#[cfg(test)]
pub(crate) mod tests;
