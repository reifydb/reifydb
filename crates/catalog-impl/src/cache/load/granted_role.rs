// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::key::identity::GrantedRoleKey;
use reifydb_transaction_api::{multi::RangeScope, transaction::Transaction};
use reifydb_value::error::ValueError;

use super::CatalogCache;
use crate::store::granted_role::convert_granted_role;

pub(crate) fn load_granted_roles(rx: &mut Transaction<'_>, catalog: &CatalogCache) -> Result<(), ValueError> {
	let range = GrantedRoleKey::full_scan();
	let stream = rx.range(range, RangeScope::All, 1024)?;

	for entry in stream {
		let multi = entry?;
		let version = multi.version;
		let ir_def = convert_granted_role(multi)?;
		catalog.set_granted_role(ir_def.identity, ir_def.role_id, version, Some(ir_def));
	}

	Ok(())
}
