// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::flow::OperatorId;
use tracing::instrument;

use crate::{
	error::StoreOperatorError,
	persistent::sqlite::{SqlitePersistent, route},
};

impl SqlitePersistent {
	#[instrument(name = "store::operator::persistent::sqlite::occupied_operators", level = "debug", skip(self))]
	pub fn occupied_operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		let tables = self.inner.tables.snapshot();
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		Ok(tables
			.into_iter()
			.filter(|(operator, mask)| !route::occupied_keyspaces(conn, *operator, *mask).is_empty())
			.map(|(operator, _)| operator)
			.collect())
	}
}
