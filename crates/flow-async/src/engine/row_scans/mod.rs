// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::{BTreeMap, HashMap, HashSet};

use reifydb_codec::{key::encoded::EncodedKey, row::bytes::EncodedBytes};
use reifydb_core::actors::flow::ScannedRows;
use reifydb_flow_window::timer::Timer;
use reifydb_model::{actors::pending::Pending, interface::catalog::flow::OperatorId};
use reifydb_store_api::operator::store::OperatorStore;
use reifydb_value::{error::ValueError, value::datetime::DateTime};

use crate::{
	operator::sink::row_ttl::{
		peek::{DuePages, due_pages},
		source::KeySource,
	},
	transaction::FlowTransaction,
};

pub const ROW_SCAN_ROWS: usize = 8_192;

type ExpiryTimer = (OperatorId, EncodedKey);

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RowScanRequest {
	pub keys: Vec<EncodedKey>,
}

#[derive(Debug, Clone, Copy)]
struct Waiting {
	due: DateTime,
	keys: Option<KeySource>,
	line: DateTime,
}

struct InFlight {
	fires: BTreeMap<ExpiryTimer, usize>,
	keys: HashSet<EncodedKey>,
}

#[derive(Default)]
pub struct RowScans {
	enabled: bool,
	waiting: BTreeMap<ExpiryTimer, Waiting>,
	in_flight: Option<InFlight>,
	fires: BTreeMap<ExpiryTimer, usize>,
	rows: Option<HashMap<EncodedKey, Option<EncodedBytes>>>,
}

impl RowScans {
	pub fn enable(&mut self, enabled: bool) {
		self.enabled = enabled;
	}

	pub fn admit(&mut self, operator: OperatorId, timer: &Timer, keys: Option<KeySource>, line: DateTime) -> bool {
		if !self.enabled {
			return true;
		}
		let key = (operator, timer.key.clone());
		if let Some(left) = self.fires.get_mut(&key).filter(|left| **left > 0) {
			*left -= 1;
			return true;
		}
		if self.in_flight.as_ref().is_none_or(|in_flight| !in_flight.fires.contains_key(&key)) {
			self.waiting.insert(
				key,
				Waiting {
					due: timer.due,
					keys,
					line,
				},
			);
		}
		false
	}

	pub fn request(&mut self, store: &OperatorStore) -> Result<Option<RowScanRequest>, ValueError> {
		if self.in_flight.is_some() || self.rows.is_some() || self.waiting.is_empty() {
			return Ok(None);
		}
		self.fires.clear();
		let mut oldest: Vec<(ExpiryTimer, Waiting)> =
			self.waiting.iter().map(|(timer, waiting)| (timer.clone(), *waiting)).collect();
		oldest.sort_by(|(left, a), (right, b)| (a.due, left).cmp(&(b.due, right)));
		let mut fires = BTreeMap::new();
		let mut keys: Vec<EncodedKey> = Vec::new();
		for (timer, waiting) in oldest {
			if keys.len() >= ROW_SCAN_ROWS {
				break;
			}
			let mut fired = 1;
			if let Some(source) = &waiting.keys {
				let DuePages {
					pages,
					keys: due,
				} = due_pages(store, timer.0, source, waiting.line, ROW_SCAN_ROWS - keys.len())?;
				keys.extend(due);
				fired = pages.max(1);
			}
			self.waiting.remove(&timer);
			fires.insert(timer, fired);
		}
		self.in_flight = Some(InFlight {
			fires,
			keys: keys.iter().cloned().collect(),
		});
		Ok(Some(RowScanRequest {
			keys,
		}))
	}

	pub fn written(&mut self, pending: &Pending) {
		if let Some(in_flight) = &mut self.in_flight {
			in_flight.keys.retain(|key| pending.write_at(key).is_none());
		}
		if let Some(rows) = &mut self.rows {
			rows.retain(|key, _| pending.write_at(key).is_none());
		}
	}

	pub fn accept(&mut self, scanned: ScannedRows) {
		let Some(in_flight) = self.in_flight.take() else {
			return;
		};
		self.fires = in_flight.fires;
		self.rows = Some(scanned.into_iter().filter(|(key, _)| in_flight.keys.contains(key)).collect());
	}

	pub fn answered(&self) -> bool {
		self.rows.is_some()
	}

	pub fn offer<T: FlowTransaction>(&mut self, txn: &mut T) {
		for (key, row) in self.rows.take().into_iter().flatten() {
			txn.pending_mut().remember(key, row);
		}
	}
}

#[cfg(test)]
mod tests;
