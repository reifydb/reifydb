// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Reverse, collections::BTreeSet, ops::Bound};

use reifydb_codec::row::pod::EncodedPodRow;
use reifydb_core::actors::flow::ForgetScanned;
use reifydb_flow_window::state::forget_pass::{dequeue, queued_group};
use reifydb_model::{
	interface::catalog::flow::OperatorId,
	internal_err,
	key::operator::state::{GroupStateKey, KeyspaceId, group::GroupId},
	state::timer::StateStore,
};
use reifydb_store_operator::{api::StateRead, store::OperatorStore};
use reifydb_value::error::ValueError;

use crate::{
	operator::{host::TxnHostContext, state::due::managed_latest_key},
	transaction::FlowTransaction,
};

pub const FORGET_SCAN_GROUPS: usize = 256;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgetScanRequest {
	pub operator: OperatorId,
	pub groups: Vec<GroupId>,
}

struct InFlight {
	operator: OperatorId,
	groups: BTreeSet<GroupId>,
}

#[derive(Default)]
pub struct ForgetScans {
	in_flight: Option<InFlight>,
	scanned: Option<ForgetScanned>,
}

impl ForgetScans {
	pub fn request(
		&mut self,
		store: &OperatorStore,
		operators: &[OperatorId],
	) -> Result<Option<ForgetScanRequest>, ValueError> {
		if self.in_flight.is_some() {
			return Ok(None);
		}
		let longest = operators
			.iter()
			.map(|operator| {
				let queue = store
					.operator_queue_snapshot(*operator, KeyspaceId::OPERATOR_QUEUE_FORGET_PASS);
				(*operator, queue)
			})
			.filter(|(_, queue)| !queue.is_empty())
			.max_by_key(|(operator, queue)| (queue.entries(), Reverse(*operator)));
		let Some((operator, queue)) = longest else {
			return Ok(None);
		};
		let groups = queue
			.peek(Bound::Unbounded, FORGET_SCAN_GROUPS)
			.iter()
			.map(|(key, _)| queued_group(key))
			.collect::<Result<Vec<GroupId>, ValueError>>()?;
		self.in_flight = Some(InFlight {
			operator,
			groups: groups.iter().copied().collect(),
		});
		Ok(Some(ForgetScanRequest {
			operator,
			groups,
		}))
	}

	pub fn cancel(&mut self, operator: OperatorId, groups: &BTreeSet<GroupId>) {
		let Some(in_flight) = self.in_flight.as_mut().filter(|in_flight| in_flight.operator == operator) else {
			return;
		};
		for group in groups {
			in_flight.groups.remove(group);
		}
	}

	pub fn accept(&mut self, scanned: ForgetScanned) {
		if self.in_flight.as_ref().is_some_and(|in_flight| in_flight.operator == scanned.operator) {
			self.scanned = Some(scanned);
		}
	}

	pub fn apply<T: FlowTransaction>(&mut self, txn: &mut T) -> Result<usize, ValueError> {
		let Some(scanned) = self.scanned.take() else {
			return Ok(0);
		};
		let Some(InFlight {
			operator,
			groups,
		}) = self.in_flight.take()
		else {
			return internal_err!("operator {} holds a forget scan nobody asked for", scanned.operator);
		};
		let still_asked = |key: &GroupStateKey| key.group().is_some_and(|group| groups.contains(&group));
		let rows: Vec<(GroupStateKey, EncodedPodRow)> =
			scanned.rows.into_iter().filter(|(key, _)| still_asked(key)).collect();
		let whole: Vec<GroupId> = scanned.whole.into_iter().filter(|group| groups.contains(group)).collect();
		let doomed: Vec<GroupStateKey> = rows
			.iter()
			.map(|(key, _)| key.clone())
			.chain(whole.iter().map(|group| managed_latest_key(*group)))
			.collect();
		let mut host = TxnHostContext::new(txn, operator);
		host.remove_root_siblings(&rows)?;
		if !doomed.is_empty() {
			host.state_remove(&doomed)?;
		}
		dequeue(&mut host, &whole)?;
		Ok(whole.len())
	}
}

#[cfg(test)]
mod tests;
