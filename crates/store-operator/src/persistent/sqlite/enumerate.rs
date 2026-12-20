// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::interface::catalog::flow::OperatorId;
use tracing::instrument;

use crate::{
	error::StoreOperatorError,
	persistent::sqlite::{SqlitePersistent, sql::STATE_OPERATORS_SQL},
};

impl SqlitePersistent {
	#[instrument(name = "store::operator::persistent::sqlite::occupied_operators", level = "debug", skip(self))]
	pub fn occupied_operators(&self) -> Result<Vec<OperatorId>, StoreOperatorError> {
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		let mut stmt = conn.prepare_cached(STATE_OPERATORS_SQL)?;
		let operators = stmt
			.query_map([], |row| row.get::<_, i64>(0))?
			.map(|operator| operator.map(|operator| OperatorId(operator as u64)))
			.collect::<Result<_, _>>()?;
		Ok(operators)
	}
}
