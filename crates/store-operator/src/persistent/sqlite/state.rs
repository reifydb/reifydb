// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Reverse, collections::HashMap, ops::Bound};

use reifydb_codec::{
	key::encoded::{EncodedKey, EncodedKeyRange},
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	key::operator::{
		keyspace::{suffix_fits, suffix_width_of},
		state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId},
	},
	metrics::scan::record_stored_rows_read,
};
use reifydb_store_api::operator::{
	error::StoreOperatorError,
	types::{OperatorBatch, Scan},
};
use reifydb_value::util::cowvec::CowVec;
use rusqlite::{Connection, params_from_iter, types::Value};
use tracing::instrument;

use crate::persistent::sqlite::{SqlitePersistent, sql::key_bound};

const READ_CHUNK: usize = 100;

const RANGE_CHUNK: usize = 64;

const GET_COLUMNS: &str = r#""key", "row""#;

const EXISTS_COLUMNS: &str = r#""key", x''"#;

fn parts(key: &EncodedKey) -> (GroupId, KeyspaceId, &[u8]) {
	OperatorStateKey::decode_inner(key.as_slice()).expect("an operator state key must name a group and a keyspace")
}

impl SqlitePersistent {
	#[instrument(name = "store::operator::persistent::sqlite::state_exists", level = "trace", skip(self, keys), fields(operator = operator.0, key_count = keys.len()))]
	pub fn state_exists(
		&self,
		operator: OperatorId,
		keys: &[&EncodedKey],
	) -> Result<Vec<bool>, StoreOperatorError> {
		if keys.is_empty() || !self.state_written() {
			return Ok(vec![false; keys.len()]);
		}
		check_widths(operator, keys)?;
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		Ok(lookup(conn, EXISTS_COLUMNS, operator, keys)?.into_iter().map(|found| found.is_some()).collect())
	}

	#[instrument(name = "store::operator::persistent::sqlite::get", level = "trace", skip(self, keys), fields(operator = operator.0, key_count = keys.len()))]
	pub fn get(
		&self,
		operator: OperatorId,
		keys: &[&EncodedKey],
	) -> Result<Vec<Option<EncodedPodRow>>, StoreOperatorError> {
		if keys.is_empty() || !self.state_written() {
			return Ok(vec![None; keys.len()]);
		}
		check_widths(operator, keys)?;
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		Ok(lookup(conn, GET_COLUMNS, operator, keys)?.into_iter().map(|found| found.map(decode_row)).collect())
	}

	#[instrument(name = "store::operator::persistent::sqlite::ranges_batch", level = "trace", skip(self, ranges, after), fields(operator = operator.0, range_count = ranges.len(), limit = limit))]
	pub fn ranges_batch(
		&self,
		operator: OperatorId,
		ranges: &[EncodedKeyRange],
		after: Option<&EncodedKey>,
		limit: u64,
		scan: Scan,
	) -> Result<OperatorBatch, StoreOperatorError> {
		if ranges.is_empty() || !self.state_written() {
			return Ok(OperatorBatch::empty());
		}
		let guard = self.read_conn();
		let Some(conn) = guard.as_ref() else {
			return Err(StoreOperatorError::Closed);
		};
		let fetch = limit_of(limit.saturating_add(1));
		let mut ordered: Vec<&EncodedKeyRange> = ranges.iter().collect();
		match scan {
			Scan::Forward => {
				ordered.sort_by(|left, right| lower_rank(&left.start).cmp(&lower_rank(&right.start)))
			}
			Scan::Backward => ordered.sort_by_key(|range| Reverse(upper_rank(&range.end))),
		}
		let joined = match joinable(&ordered, after, scan) {
			true => scan_joined(conn, operator, &ordered, fetch)?,
			false => None,
		};
		let rows = match joined {
			Some(rows) => rows,
			None => {
				let mut cursor = after.cloned();
				let mut rows: Vec<(EncodedKey, Vec<u8>)> = Vec::new();
				for range in ordered {
					if rows.len() >= fetch {
						break;
					}
					let page = scan_range(
						conn,
						operator,
						range,
						cursor.as_ref(),
						fetch - rows.len(),
						scan,
					)?;
					if let Some((key, _)) = page.last() {
						cursor = Some(key.clone());
					}
					rows.extend(page);
				}
				rows
			}
		};
		record_stored_rows_read(rows.len() as u64);
		let items: Vec<(GroupStateKey, EncodedPodRow)> = rows
			.into_iter()
			.map(|(key, bytes)| (GroupStateKey::bound_unchecked(key), decode_row(bytes)))
			.collect();
		Ok(into_batch(items, limit))
	}
}

fn lower_rank(bound: &Bound<EncodedKey>) -> (Option<&[u8]>, bool) {
	match bound {
		Bound::Unbounded => (None, false),
		Bound::Included(key) => (Some(key.as_slice()), false),
		Bound::Excluded(key) => (Some(key.as_slice()), true),
	}
}

fn upper_rank(bound: &Bound<EncodedKey>) -> (bool, Option<&[u8]>, bool) {
	match bound {
		Bound::Unbounded => (true, None, false),
		Bound::Included(key) => (false, Some(key.as_slice()), true),
		Bound::Excluded(key) => (false, Some(key.as_slice()), false),
	}
}

fn past(bound: &Bound<EncodedKey>, cursor: Option<&EncodedKey>, scan: Scan) -> Bound<EncodedKey> {
	let Some(cursor) = cursor else {
		return bound.clone();
	};
	match (bound, scan) {
		(Bound::Included(key) | Bound::Excluded(key), Scan::Forward) if key > cursor => bound.clone(),
		(Bound::Included(key) | Bound::Excluded(key), Scan::Backward) if key < cursor => bound.clone(),
		_ => Bound::Excluded(cursor.clone()),
	}
}

fn scan_range(
	conn: &Connection,
	operator: OperatorId,
	range: &EncodedKeyRange,
	cursor: Option<&EncodedKey>,
	limit: usize,
	scan: Scan,
) -> Result<Vec<(EncodedKey, Vec<u8>)>, StoreOperatorError> {
	let (start, end, order) = match scan {
		Scan::Forward => (past(&range.start, cursor, scan), range.end.clone(), "ASC"),
		Scan::Backward => (range.start.clone(), past(&range.end, cursor, scan), "DESC"),
	};
	let mut params = vec![Value::Integer(operator.0 as i64)];
	let lower = key_bound(&start, ">=", ">", &mut params);
	let upper = key_bound(&end, "<=", "<", &mut params);
	params.push(Value::Integer(i64::try_from(limit).unwrap_or(i64::MAX)));
	let sql = format!(
		r#"SELECT "key", "row" FROM "operator_state" WHERE "operator" = ?1{lower}{upper} ORDER BY "key" {order} LIMIT ?{}"#,
		params.len()
	);
	let mut stmt = conn.prepare_cached(&sql)?;
	let rows = stmt
		.query_map(params_from_iter(params), |row| {
			Ok((EncodedKey::new(row.get::<_, Vec<u8>>(0)?), row.get::<_, Vec<u8>>(1)?))
		})?
		.collect::<Result<_, _>>()?;
	Ok(rows)
}

fn joinable(ranges: &[&EncodedKeyRange], after: Option<&EncodedKey>, scan: Scan) -> bool {
	scan == Scan::Forward
		&& after.is_none()
		&& ranges.len() >= 4
		&& ranges
			.iter()
			.all(|range| matches!((&range.start, &range.end), (Bound::Included(_), Bound::Excluded(_))))
		&& ranges.windows(2).all(|pair| match (&pair[0].end, &pair[1].start) {
			(Bound::Excluded(end), Bound::Included(start)) => end <= start,
			_ => false,
		})
}

fn scan_joined(
	conn: &Connection,
	operator: OperatorId,
	ranges: &[&EncodedKeyRange],
	fetch: usize,
) -> Result<Option<Vec<(EncodedKey, Vec<u8>)>>, StoreOperatorError> {
	let mut rows: Vec<(EncodedKey, Vec<u8>)> = Vec::new();
	for chunk in ranges.chunks(RANGE_CHUNK) {
		if rows.len() >= fetch {
			break;
		}
		let ask = fetch - rows.len();
		let values = (0..chunk.len())
			.map(|at| format!("(?{}, ?{})", 2 * at + 2, 2 * at + 3))
			.collect::<Vec<_>>()
			.join(", ");
		let sql = format!(
			r#"WITH "r"("lo", "hi") AS (VALUES {values}) SELECT "s"."key", "s"."row" FROM "r" CROSS JOIN "operator_state" AS "s" WHERE "s"."operator" = ?1 AND "s"."key" >= "r"."lo" AND "s"."key" < "r"."hi" LIMIT ?{}"#,
			2 * chunk.len() + 2
		);
		let mut params = Vec::with_capacity(2 * chunk.len() + 2);
		params.push(Value::Integer(operator.0 as i64));
		for range in chunk {
			let (Bound::Included(lo), Bound::Excluded(hi)) = (&range.start, &range.end) else {
				return Ok(None);
			};
			params.push(Value::Blob(lo.as_slice().to_vec()));
			params.push(Value::Blob(hi.as_slice().to_vec()));
		}
		params.push(Value::Integer(i64::try_from(ask).unwrap_or(i64::MAX)));
		let mut stmt = conn.prepare_cached(&sql)?;
		let mut page: Vec<(EncodedKey, Vec<u8>)> = stmt
			.query_map(params_from_iter(params), |row| {
				Ok((EncodedKey::new(row.get::<_, Vec<u8>>(0)?), row.get::<_, Vec<u8>>(1)?))
			})?
			.collect::<Result<_, _>>()?;
		if !page.windows(2).all(|pair| pair[0].0 < pair[1].0) {
			if page.len() >= ask {
				return Ok(None);
			}
			page.sort_by(|left, right| left.0.cmp(&right.0));
		}
		rows.extend(page);
	}
	Ok(Some(rows))
}

fn lookup(
	conn: &Connection,
	columns: &str,
	operator: OperatorId,
	keys: &[&EncodedKey],
) -> Result<Vec<Option<Vec<u8>>>, StoreOperatorError> {
	let mut wanted: HashMap<&[u8], Vec<usize>> = HashMap::with_capacity(keys.len());
	for (index, key) in keys.iter().enumerate() {
		wanted.entry(key.as_slice()).or_default().push(index);
	}
	let distinct: Vec<&[u8]> = wanted.keys().copied().collect();
	let mut answers = vec![None; keys.len()];
	for chunk in distinct.chunks(READ_CHUNK) {
		let slots = (2..chunk.len() + 2).map(|at| format!("?{at}")).collect::<Vec<_>>().join(", ");
		let sql = format!(
			r#"SELECT {columns} FROM "operator_state" WHERE "operator" = ?1 AND "key" IN ({slots})"#
		);
		let mut params = Vec::with_capacity(chunk.len() + 1);
		params.push(Value::Integer(operator.0 as i64));
		params.extend(chunk.iter().map(|key| Value::Blob(key.to_vec())));
		let mut stmt = conn.prepare_cached(&sql)?;
		let mut rows = stmt.query(params_from_iter(params))?;
		while let Some(row) = rows.next()? {
			let key: Vec<u8> = row.get(0)?;
			let payload: Vec<u8> = row.get(1)?;
			if let Some(indices) = wanted.get(key.as_slice()) {
				for index in indices {
					answers[*index] = Some(payload.clone());
				}
			}
		}
	}
	Ok(answers)
}

fn check_widths(operator: OperatorId, keys: &[&EncodedKey]) -> Result<(), StoreOperatorError> {
	for key in keys {
		let (_, keyspace, suffix) = parts(key);
		if let Some(expected) = suffix_width_of(keyspace)
			&& suffix_fits(keyspace, suffix.len()) == Some(false)
		{
			return Err(StoreOperatorError::SuffixWidth {
				operator,
				keyspace,
				expected,
				found: suffix.len(),
			});
		}
	}
	Ok(())
}

fn limit_of(batch: u64) -> usize {
	usize::try_from(batch).unwrap_or(usize::MAX)
}

fn into_batch(mut items: Vec<(GroupStateKey, EncodedPodRow)>, batch: u64) -> OperatorBatch {
	let limit = limit_of(batch);
	let has_more = items.len() > limit;
	items.truncate(limit);
	OperatorBatch {
		items,
		has_more,
	}
}

fn decode_row(bytes: Vec<u8>) -> EncodedPodRow {
	EncodedPodRow::from(EncodedBytes(CowVec::new(bytes)))
}
