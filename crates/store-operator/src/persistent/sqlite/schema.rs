// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use rusqlite::Connection;

use crate::persistent::sqlite::{
	operator_queue::create_tables,
	sql::{CHECKPOINT_SCHEMA_SQL, META_SCHEMA_SQL, STATE_SCHEMA_SQL},
};

pub(crate) fn ensure_schema(conn: &Connection) {
	conn.execute_batch(CHECKPOINT_SCHEMA_SQL).expect("operator state schema could not be created");
	conn.execute_batch(META_SCHEMA_SQL).expect("operator meta schema could not be created");
	conn.execute_batch(STATE_SCHEMA_SQL).expect("operator state table could not be created");
	create_tables(conn);
}
