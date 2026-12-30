// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::{
	interface::catalog::id::routine::HandlerId,
	key::{
		catalog::handler::{HandlerKey, VariantHandlerKey},
		namespace::NamespaceHandlerKey,
	},
};
use reifydb_transaction_api::transaction::{Transaction, admin::AdminTransaction};
use reifydb_value::error::ValueError;

use crate::CatalogStore;

impl CatalogStore {
	pub(crate) fn drop_handler(txn: &mut AdminTransaction, id: HandlerId) -> Result<(), ValueError> {
		let Some(handler) = Self::find_handler(&mut Transaction::Admin(&mut *txn), id)? else {
			return Ok(());
		};

		txn.remove(vec![(
			VariantHandlerKey::new(
				handler.namespace,
				handler.variant.sumtype_id,
				handler.variant.variant_tag,
				id,
			)
			.into(),
			None,
		)])?;

		txn.remove(vec![(NamespaceHandlerKey::new(handler.namespace, id).into(), None)])?;

		txn.remove(vec![(HandlerKey::new(id).into(), None)])?;

		Ok(())
	}
}
