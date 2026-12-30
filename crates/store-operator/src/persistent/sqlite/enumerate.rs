// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::interface::catalog::flow::OperatorId;
use reifydb_store_api::operator::error::StoreOperatorError;
use rusqlite::{params_from_iter, types::Value};
use tracing::instrument;

use crate::persistent::sqlite::{
	SqlitePersistent,
	sql::{STATE_KEY_COUNT_SQL, STATE_KEYS_AFTER_SQL, STATE_KEYS_SQL, STATE_OPERATORS_SQL},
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

	#[instrument(name = "store::operator::persistent::sqlite::state_keys", level = "trace", skip(self, after), fields(operator = operator.0, limit = limit))]
	pub fn state_keys(
		&self,
		operator: OperatorId,
		after: Option<&EncodedKey>,
		limit: usize,
	) -> Result<Vec<EncodedKey>, StoreOperatorError> {
		if limit == 0 || !self.state_written() {
			return Ok(Vec::new());
		}
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		let limit = Value::Integer(i64::try_from(limit).unwrap_or(i64::MAX));
		let operator = Value::Integer(operator.0 as i64);
		let keys = match after {
			Some(after) => conn
				.prepare_cached(STATE_KEYS_AFTER_SQL)?
				.query_map(params_from_iter([operator, Value::Blob(after.to_vec()), limit]), |row| {
					row.get::<_, Vec<u8>>(0)
				})?
				.map(|key| key.map(EncodedKey::new))
				.collect::<Result<_, _>>()?,
			None => conn
				.prepare_cached(STATE_KEYS_SQL)?
				.query_map(params_from_iter([operator, limit]), |row| row.get::<_, Vec<u8>>(0))?
				.map(|key| key.map(EncodedKey::new))
				.collect::<Result<_, _>>()?,
		};
		Ok(keys)
	}

	#[instrument(name = "store::operator::persistent::sqlite::state_key_count", level = "trace", skip(self), fields(operator = operator.0))]
	pub fn state_key_count(&self, operator: OperatorId) -> Result<u64, StoreOperatorError> {
		if !self.state_written() {
			return Ok(0);
		}
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		let count: i64 =
			conn.prepare_cached(STATE_KEY_COUNT_SQL)?.query_row([operator.0 as i64], |row| row.get(0))?;
		Ok(count as u64)
	}
}
