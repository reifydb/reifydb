// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::catalog::EncodedCatalogRow;
use reifydb_core::{
	interface::catalog::{id::object::RelationshipId, relationship::Relationship},
	key::catalog::object::RelationshipKey,
};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::error::ValueError;

use crate::{CatalogStore, store::relationship::list::decode_relationship_row};

impl CatalogStore {
	pub(crate) fn find_relationship(
		rx: &mut Transaction<'_>,
		id: RelationshipId,
	) -> Result<Option<Relationship>, ValueError> {
		let multi = match rx.get(&[RelationshipKey::new(id).into()])?.pop().flatten() {
			Some(multi) => multi,
			None => return Ok(None),
		};
		Ok(Some(decode_relationship_row(EncodedCatalogRow::view(&multi.bytes))?))
	}
}
