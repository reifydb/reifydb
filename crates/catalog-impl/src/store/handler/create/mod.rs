// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_catalog_api::error::{CatalogError, kind::CatalogObjectKind};
use reifydb_model::{
	interface::catalog::{handler::Handler, id::object::NamespaceId},
	key::{
		catalog::handler::{HandlerKey, VariantHandlerKey},
		namespace::NamespaceHandlerKey,
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::{error::ValueError, fragment::Fragment, value::sumtype::VariantRef};

use crate::{
	CatalogStore,
	store::{
		handler::shape::{handler as handler_shape, handler_namespace},
		sequence::system::SystemSequence,
	},
};

#[derive(Debug, Clone)]
pub struct HandlerToCreate {
	pub name: Fragment,
	pub namespace: NamespaceId,
	pub variant: VariantRef,
	pub body_source: String,
}

impl CatalogStore {
	pub(crate) fn create_handler(
		txn: &mut AdminTransaction,
		to_create: HandlerToCreate,
	) -> Result<Handler, ValueError> {
		let namespace_id = to_create.namespace;

		if let Some(_existing) = CatalogStore::find_handler_by_name(
			&mut Transaction::Admin(&mut *txn),
			namespace_id,
			to_create.name.text(),
		)? {
			let namespace = CatalogStore::get_namespace(&mut Transaction::Admin(&mut *txn), namespace_id)?;
			return Err(CatalogError::AlreadyExists {
				kind: CatalogObjectKind::Handler,
				namespace: namespace.name().to_string(),
				name: to_create.name.text().to_string(),
				fragment: to_create.name.clone(),
			}
			.into());
		}

		let handler_id = SystemSequence::next_handler_id(txn)?;

		let mut row = handler_shape::allocate();
		handler_shape::set_id(&mut row, u64::from(handler_id));
		handler_shape::set_namespace(&mut row, u64::from(namespace_id));
		handler_shape::set_name(&mut row, to_create.name.text());
		handler_shape::set_on_sumtype_id(&mut row, u64::from(to_create.variant.sumtype_id));
		handler_shape::set_on_variant_tag(&mut row, to_create.variant.variant_tag);
		handler_shape::set_body_source(&mut row, &to_create.body_source);

		txn.set(vec![(HandlerKey::new(handler_id).into(), row.freeze().into())])?;

		let mut ns_row = handler_namespace::allocate();
		handler_namespace::set_id(&mut ns_row, u64::from(handler_id));
		handler_namespace::set_name(&mut ns_row, to_create.name.text());

		txn.set(vec![(NamespaceHandlerKey::new(namespace_id, handler_id).into(), ns_row.freeze().into())])?;

		let mut var_row = handler_namespace::allocate();
		handler_namespace::set_id(&mut var_row, u64::from(handler_id));
		handler_namespace::set_name(&mut var_row, to_create.name.text());

		txn.set(vec![(
			VariantHandlerKey::new(
				namespace_id,
				to_create.variant.sumtype_id,
				to_create.variant.variant_tag,
				handler_id,
			)
			.into(),
			var_row.freeze().into(),
		)])?;

		Ok(Handler {
			id: handler_id,
			namespace: namespace_id,
			name: to_create.name.text().to_string(),
			variant: to_create.variant,
			body_source: to_create.body_source,
		})
	}
}

#[cfg(test)]
pub mod tests;
