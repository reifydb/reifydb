// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	slice::Iter,
	sync::{Mutex, PoisonError},
};

use reifydb_codec::result_set::ResultSet;
use reifydb_value::value::{Value, duration::Duration, queue::claim_count::ClaimCount};
use serde_json::Value as JsonValue;

const TOKEN_COLUMN: &str = "token";

#[derive(Debug, Clone, Default)]
pub struct DurableConsumeOptions {
	pub batch: Option<ClaimCount>,
	pub lease_ttl: Option<Duration>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum DurableMark {
	Accept,
	Release,
	Reject,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DurableRecord {
	pub token: String,
	pub values: Vec<(String, Value)>,
}

impl DurableRecord {
	pub fn value(&self, column: &str) -> Option<&Value> {
		self.values.iter().find(|(name, _)| name == column).map(|(_, value)| value)
	}
}

#[derive(Debug)]
pub struct DurableRecords {
	pub durable_consumer_id: String,
	pub content_type: String,
	pub body: JsonValue,
	pub result_sets: Vec<ResultSet>,
	pub decode_error: Option<String>,
	records: Vec<DurableRecord>,
	marks: Mutex<Vec<(String, DurableMark)>>,
	#[cfg(feature = "grpc")]
	connection_id: Option<String>,
}

impl DurableRecords {
	pub(crate) fn decoded(
		durable_consumer_id: String,
		content_type: String,
		body: JsonValue,
		decoded: Result<Vec<ResultSet>, String>,
	) -> Self {
		let (result_sets, records, decode_error) = match decoded {
			Ok(result_sets) => match records_of(&result_sets) {
				Ok(records) => (result_sets, records, None),
				Err(error) => (result_sets, Vec::new(), Some(error)),
			},
			Err(error) => (Vec::new(), Vec::new(), Some(error)),
		};
		Self {
			durable_consumer_id,
			content_type,
			body,
			result_sets,
			decode_error,
			records,
			marks: Mutex::new(Vec::new()),
			#[cfg(feature = "grpc")]
			connection_id: None,
		}
	}

	#[cfg(feature = "grpc")]
	pub(crate) fn on_connection(mut self, connection_id: String) -> Self {
		self.connection_id = Some(connection_id);
		self
	}

	#[cfg(feature = "grpc")]
	pub(crate) fn connection_id(&self) -> Option<&str> {
		self.connection_id.as_deref()
	}

	pub fn iter(&self) -> Iter<'_, DurableRecord> {
		self.records.iter()
	}

	pub fn len(&self) -> usize {
		self.records.len()
	}

	pub fn is_empty(&self) -> bool {
		self.records.is_empty()
	}

	pub fn mark_accept(&self, record: &DurableRecord) {
		self.mark(record, DurableMark::Accept);
	}

	pub fn mark_release(&self, record: &DurableRecord) {
		self.mark(record, DurableMark::Release);
	}

	pub fn mark_reject(&self, record: &DurableRecord) {
		self.mark(record, DurableMark::Reject);
	}

	fn mark(&self, record: &DurableRecord, mark: DurableMark) {
		let mut marks = self.marks.lock().unwrap_or_else(PoisonError::into_inner);
		match marks.iter_mut().find(|(token, _)| *token == record.token) {
			Some(marked) => marked.1 = mark,
			None => marks.push((record.token.clone(), mark)),
		}
	}

	pub(crate) fn marked(&self, mark: DurableMark) -> Vec<String> {
		self.marks
			.lock()
			.unwrap_or_else(PoisonError::into_inner)
			.iter()
			.filter(|(_, marked)| *marked == mark)
			.map(|(token, _)| token.clone())
			.collect()
	}

	pub(crate) fn tokens(&self) -> Vec<String> {
		self.records.iter().map(|record| record.token.clone()).collect()
	}
}

impl<'a> IntoIterator for &'a DurableRecords {
	type Item = &'a DurableRecord;
	type IntoIter = Iter<'a, DurableRecord>;

	fn into_iter(self) -> Self::IntoIter {
		self.iter()
	}
}

fn records_of(result_sets: &[ResultSet]) -> Result<Vec<DurableRecord>, String> {
	let mut records = Vec::new();
	for result_set in result_sets {
		for values in result_set.to_rows() {
			let token = match values.iter().find(|(name, _)| name == TOKEN_COLUMN) {
				Some((_, Value::Utf8(token))) => token.clone(),
				Some((_, other)) => {
					return Err(format!("record token must be utf8, got {}", other.get_type()));
				}
				None => return Err(format!("records carry no `{TOKEN_COLUMN}` column")),
			};
			records.push(DurableRecord {
				token,
				values,
			});
		}
	}
	Ok(records)
}

#[cfg(test)]
mod tests;
