// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, num::NonZeroUsize, ops::Bound};

use reifydb_codec::row::{operator::state::OperatorState, pod::EncodedPodRow};
use reifydb_model::{
	common::OperatorClass,
	key::operator::state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, mask::KeyspaceMask},
	state::{batch::StateBatch, timer::ScannedCell},
};

use crate::{
	error::SdkError,
	flow::{
		operator::{
			context::{
				GuestBound, GuestState,
				check::{check_class_batch, class_framed, class_keyspace, guest_sweep_mask},
			},
			state::{decode_payload, encode_payload},
		},
		port::{HostPort, RangePage},
	},
};

pub struct PortState<'a, P> {
	port: RefCell<&'a mut P>,
	class: OperatorClass,
	page: NonZeroUsize,
}

impl<'a, P: HostPort> PortState<'a, P> {
	pub(crate) fn new(port: &'a mut P, class: OperatorClass, page: NonZeroUsize) -> Self {
		Self {
			port: RefCell::new(port),
			class,
			page,
		}
	}

	fn framed<'k>(&self, keys: impl IntoIterator<Item = &'k GroupStateKey>) -> Result<(), SdkError> {
		keys.into_iter().try_for_each(|key| class_framed(self.class, key))
	}

	fn fetch(&self, keys: &[GroupStateKey]) -> Result<Vec<Option<EncodedPodRow>>, SdkError> {
		self.framed(keys)?;
		let rows = self.port.borrow_mut().state_get(keys)?;
		if rows.len() != keys.len() {
			return Err(SdkError::Other(format!(
				"the host answered {} rows for {} state keys",
				rows.len(),
				keys.len()
			)));
		}
		Ok(rows)
	}
}

fn resume_after(
	start: Bound<&[u8]>,
	before: Option<&[u8]>,
	asked: NonZeroUsize,
	rows: &[(GroupStateKey, EncodedPodRow)],
	resume: Option<Bound<Vec<u8>>>,
) -> Result<Option<Vec<u8>>, SdkError> {
	if rows.len() > asked.get() {
		return Err(SdkError::Other(format!(
			"the host answered a state range page of {asked} rows with {} rows",
			rows.len()
		)));
	}
	let resume = match resume {
		None => return Ok(None),
		Some(Bound::Excluded(resume)) => resume,
		Some(other) => {
			return Err(SdkError::Other(format!(
				"a state range must resume after an excluded key, the host answered {other:?}"
			)));
		}
	};
	let moves = match (before, start) {
		(Some(before), _) => resume.as_slice() > before,
		(None, Bound::Unbounded) => true,
		(None, Bound::Included(start)) => resume.as_slice() >= start,
		(None, Bound::Excluded(start)) => resume.as_slice() > start,
	};
	if !moves {
		return Err(SdkError::Other(format!(
			"a state range must move forward, the host answered {resume:?} after {before:?} in a range from {start:?}"
		)));
	}
	let last = rows.last().and_then(|(key, _)| OperatorStateKey::decode_inner(key.as_slice()));
	if !last.is_some_and(|(_, _, suffix)| suffix == resume.as_slice()) {
		return Err(SdkError::Other(format!(
			"a state range must resume after the last row of its page, the host answered {resume:?}"
		)));
	}
	Ok(Some(resume))
}

impl<P: HostPort> GuestState for PortState<'_, P> {
	fn get<T>(&self, keys: &[GroupStateKey]) -> Result<Vec<Option<T>>, SdkError>
	where
		T: OperatorState,
	{
		self.fetch(keys)?.iter().map(|row| row.as_ref().map(decode_payload).transpose()).collect()
	}

	fn set<T>(&mut self, rows: &[(GroupStateKey, T)]) -> Result<(), SdkError>
	where
		T: OperatorState,
	{
		let mut encoded = Vec::with_capacity(rows.len());
		for (key, value) in rows {
			encoded.push((key.clone(), encode_payload(value)?));
		}
		self.set_bytes(encoded)
	}

	fn remove(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError> {
		self.remove_bytes(keys)
	}

	fn contains(&self, keys: &[GroupStateKey]) -> Result<Vec<bool>, SdkError> {
		Ok(self.fetch(keys)?.iter().map(Option::is_some).collect())
	}

	fn get_bytes(
		&self,
		keys: &[GroupStateKey],
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), SdkError>,
	) -> Result<(), SdkError> {
		for (key, row) in keys.iter().zip(self.fetch(keys)?) {
			if let Some(row) = row {
				visit(key.clone(), row)?;
			}
		}
		Ok(())
	}

	fn set_bytes(&mut self, rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Result<(), SdkError> {
		self.framed(rows.iter().map(|(key, _)| key))?;
		if rows.is_empty() {
			return Ok(());
		}
		self.port.get_mut().state_set(rows)
	}

	fn remove_bytes(&mut self, keys: &[GroupStateKey]) -> Result<(), SdkError> {
		self.framed(keys)?;
		if keys.is_empty() {
			return Ok(());
		}
		self.port.get_mut().state_remove(keys)
	}

	fn batch_bytes(&mut self, keys: Vec<GroupStateKey>) -> Result<StateBatch, SdkError> {
		self.framed(&keys)?;
		self.port.get_mut().state_batch(keys)
	}

	fn write_batch_bytes(&mut self, batch: StateBatch) -> Result<(), SdkError> {
		check_class_batch(self.class, &batch)?;
		self.port.get_mut().state_write_batch(batch)
	}

	fn range_bytes_visit(
		&self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: GuestBound<'_>,
		end: GuestBound<'_>,
		limit: Option<usize>,
		visit: &mut dyn FnMut(GroupStateKey, EncodedPodRow) -> Result<(), SdkError>,
	) -> Result<(), SdkError> {
		class_keyspace(self.class, keyspace)?;
		let mut wanted = limit;
		let mut resume: Option<Vec<u8>> = None;
		loop {
			let asked = match wanted.map(NonZeroUsize::new) {
				None => self.page,
				Some(Some(wanted)) => self.page.min(wanted),
				Some(None) => return Ok(()),
			};
			let from = match &resume {
				Some(last) => Bound::Excluded(last.as_slice()),
				None => start.to_bound(),
			};
			let RangePage {
				rows,
				resume: answered,
			} = self.port.borrow_mut().state_range(group, keyspace, from, end.to_bound(), asked)?;
			let next = resume_after(start.to_bound(), resume.as_deref(), asked, &rows, answered)?;
			wanted = wanted.map(|wanted| wanted - rows.len());
			for (key, row) in rows {
				visit(key, row)?;
			}
			if next.is_none() {
				return Ok(());
			}
			resume = next;
		}
	}

	fn sweep_bytes(
		&self,
		groups: &[GroupId],
		limit: usize,
		keyspaces: KeyspaceMask,
	) -> Result<(Vec<(GroupStateKey, EncodedPodRow)>, bool), SdkError> {
		self.port.borrow_mut().state_sweep(groups, limit, guest_sweep_mask(keyspaces))
	}

	fn take_scanned_cells(&mut self) -> Result<Vec<ScannedCell>, SdkError> {
		self.port.get_mut().take_scanned_cells()
	}

	fn last_bytes(
		&self,
		group: GroupId,
		keyspace: KeyspaceId,
		start: GuestBound<'_>,
		end: GuestBound<'_>,
	) -> Result<Option<(GroupStateKey, EncodedPodRow)>, SdkError> {
		class_keyspace(self.class, keyspace)?;
		self.port.borrow_mut().state_last(group, keyspace, start.to_bound(), end.to_bound())
	}
}
