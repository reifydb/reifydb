// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::ops::Bound;

use reifydb_codec::key::encoded::EncodedKey;
use rusqlite::types::Value;

pub(crate) const CHECKPOINT_GET_SQL: &str =
	r#"SELECT "version", "lsn", "head" FROM "flow_checkpoint" WHERE "flow" = ?1"#;

pub(crate) const CHECKPOINT_SET_SQL: &str = r#"INSERT INTO "flow_checkpoint" ("flow", "version", "lsn", "head") VALUES (?1, ?2, ?3, ?4)
	   ON CONFLICT ("flow") DO UPDATE SET "version" = excluded."version", "lsn" = excluded."lsn", "head" = excluded."head""#;

pub(crate) const CHECKPOINT_REMOVE_SQL: &str = r#"DELETE FROM "flow_checkpoint" WHERE "flow" = ?1"#;

pub(crate) const LOWEST_CHECKPOINT_SQL: &str = r#"SELECT MIN("version") FROM "flow_checkpoint""#;

pub(crate) const LOWEST_CHECKPOINT_LSN_SQL: &str = r#"SELECT MIN("lsn") FROM "flow_checkpoint""#;

pub(crate) const CHECKPOINT_LIST_SQL: &str = r#"SELECT "flow" FROM "flow_checkpoint" ORDER BY "flow" ASC"#;

pub(crate) const CHECKPOINT_SCHEMA_SQL: &str = r#"CREATE TABLE IF NOT EXISTS "flow_checkpoint" (
	"flow" INTEGER NOT NULL PRIMARY KEY,
	"version" INTEGER NOT NULL,
	"lsn" INTEGER NOT NULL,
	"head" INTEGER
) WITHOUT ROWID;"#;

pub(crate) const SAVED_LSN_GET_SQL: &str = r#"SELECT "value" FROM "store_meta" WHERE "key" = 'saved_lsn'"#;

pub(crate) const SAVED_LSN_SET_SQL: &str = r#"INSERT INTO "store_meta" ("key", "value") VALUES ('saved_lsn', ?1)
	   ON CONFLICT ("key") DO UPDATE SET "value" = excluded."value""#;

pub(crate) const META_SCHEMA_SQL: &str = r#"CREATE TABLE IF NOT EXISTS "store_meta" (
	"key" TEXT NOT NULL PRIMARY KEY,
	"value" BLOB NOT NULL
) WITHOUT ROWID;"#;

pub(crate) const STATE_SCHEMA_SQL: &str = r#"CREATE TABLE IF NOT EXISTS "operator_state" (
	"operator" INTEGER NOT NULL,
	"key" BLOB NOT NULL,
	"row" BLOB NOT NULL,
	PRIMARY KEY ("operator", "key")
) WITHOUT ROWID;"#;

pub(crate) const STATE_ANY_SQL: &str = r#"SELECT EXISTS (SELECT 1 FROM "operator_state")"#;

pub(crate) const STATE_OPERATORS_SQL: &str = r#"SELECT DISTINCT "operator" FROM "operator_state" ORDER BY "operator""#;

pub(crate) const STATE_KEYS_SQL: &str =
	r#"SELECT "key" FROM "operator_state" WHERE "operator" = ?1 ORDER BY "key" ASC LIMIT ?2"#;

pub(crate) const STATE_KEYS_AFTER_SQL: &str =
	r#"SELECT "key" FROM "operator_state" WHERE "operator" = ?1 AND "key" > ?2 ORDER BY "key" ASC LIMIT ?3"#;

pub(crate) const STATE_KEY_COUNT_SQL: &str = r#"SELECT count(*) FROM "operator_state" WHERE "operator" = ?1"#;

pub(crate) const STATE_DROP_SQL: &str = r#"DELETE FROM "operator_state" WHERE "operator" = ?1"#;

pub(crate) fn key_bound(
	bound: &Bound<EncodedKey>,
	inclusive: &str,
	exclusive: &str,
	params: &mut Vec<Value>,
) -> String {
	let (op, key) = match bound {
		Bound::Unbounded => return String::new(),
		Bound::Included(key) => (inclusive, key),
		Bound::Excluded(key) => (exclusive, key),
	};
	params.push(Value::Blob(key.as_slice().to_vec()));
	format!(r#" AND "key" {op} ?{}"#, params.len())
}
