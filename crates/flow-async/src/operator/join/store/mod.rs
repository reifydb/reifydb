// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::RefCell,
	collections::{BTreeMap, HashMap, HashSet},
	ops::Bound,
	slice::from_ref,
};

use reifydb_codec::row::{
	bytes::EncodedBytes,
	operator::state::{decode_body, encode},
	pod::EncodedPodRow,
	shape::{RowFamily, RowShape, RowShapeField, number::OperatorShapeNumber},
};
use reifydb_model::{
	interface::catalog::config::ConfigKey,
	internal,
	key::{
		operator::{
			keyspace::join::{JoinLeft, JoinRight, JoinSchema, JoinShapeKey},
			state::{GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, mask::KeyspaceMask},
			traits::Keyspace,
		},
		typed::direction::Asc,
	},
	state::{
		join::ContentVersion,
		timer::sweep_order,
		typed::{SuffixBytes, TypedStateStore, typed_key},
	},
};
use reifydb_value::{
	error::ValueError,
	util::{cowvec::CowVec, hash::Hash128},
	value::{row_number::RowNumber, value_type::ValueType},
};
use tracing::instrument;

use super::state::JoinSide;
use crate::{error::FlowAsyncError, operator::host::HostContext};

const GROUPS_PER_SWEEP: usize = 64;

pub(crate) fn body_bytes(row: &EncodedPodRow) -> EncodedBytes {
	EncodedBytes(CowVec::new(row.body().to_vec()))
}

pub(crate) struct Store {
	side: JoinSide,
	enums: HashMap<String, ValueType>,
	held: RefCell<HashMap<GroupId, BTreeMap<RowNumber, EncodedPodRow>>>,
}

pub(crate) fn prefetch(host: &mut dyn HostContext, stores: &[&Store], groups: &[GroupId]) -> Result<(), ValueError> {
	let mut missing = sweep_order(groups);
	missing.retain(|group| stores.iter().any(|store| !store.held.borrow().contains_key(group)));
	if missing.len() < 2 {
		return Ok(());
	}
	let limit = host.config_uint64(ConfigKey::FlowJoinProbeBlockSize) as usize;
	let keyspaces = KeyspaceMask::of(stores.iter().map(|store| store.keyspace()));
	for chunk in missing.chunks(GROUPS_PER_SWEEP) {
		let sweep = host.group_sweep(chunk, limit, keyspaces)?;
		let mut swept: HashMap<(GroupId, KeyspaceId), BTreeMap<RowNumber, EncodedPodRow>> = HashMap::new();
		let mut last = None;
		for (key, row) in sweep.rows {
			let (group, keyspace, suffix) = OperatorStateKey::decode_inner(key.as_slice())
				.expect("a group state key must decode as its own framing");
			let number = <Asc<RowNumber> as SuffixBytes>::from_suffix_bytes(suffix)
				.expect("a stored join row must be keyed by its row number");
			swept.entry((group, keyspace)).or_default().insert(number.0, row);
			last = Some(group);
		}
		let whole = match (sweep.complete, last) {
			(true, _) => chunk,
			(false, None) => &[],
			(false, Some(last)) => {
				let cut = chunk
					.iter()
					.position(|group| *group == last)
					.expect("a sweep returns rows of the groups it was asked for");
				&chunk[..cut]
			}
		};
		for store in stores {
			let mut held = store.held.borrow_mut();
			for group in whole {
				held.entry(*group).or_insert_with(|| {
					swept.remove(&(*group, store.keyspace())).unwrap_or_default()
				});
			}
		}
	}
	Ok(())
}

impl Store {
	pub(crate) fn new(side: JoinSide, enums: Vec<(String, ValueType)>) -> Self {
		Self {
			side,
			enums: enums.into_iter().collect(),
			held: RefCell::default(),
		}
	}

	pub(crate) fn release(&self) {
		self.held.borrow_mut().clear();
	}

	pub(crate) fn held_versions(&self) -> Vec<(GroupId, RowNumber, ContentVersion)> {
		self.held
			.borrow()
			.iter()
			.flat_map(|(group, rows)| {
				rows.iter().map(|(number, row)| (*group, *number, ContentVersion::of(&body_bytes(row))))
			})
			.collect()
	}

	fn keyspace(&self) -> KeyspaceId {
		match self.side {
			JoinSide::Left => JoinLeft::ID,
			JoinSide::Right => JoinRight::ID,
		}
	}

	pub(crate) fn enum_type(&self, name: &str) -> Option<&ValueType> {
		self.enums.get(name)
	}

	pub(crate) fn side(&self) -> JoinSide {
		self.side
	}

	pub(crate) fn group_of(&self, hash: &Hash128) -> GroupId {
		GroupId::hashed(*hash)
	}

	fn shape_key(&self, number: OperatorShapeNumber) -> GroupStateKey {
		typed_key::<JoinSchema>(
			GroupId::ROOT,
			&JoinShapeKey {
				side: Asc(self.side.tag()),
				number: Asc(u64::from(number.0)),
			},
		)
	}

	fn read_row(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		row_number: RowNumber,
	) -> Result<Option<EncodedPodRow>, ValueError> {
		let suffix = Asc(row_number);
		match self.side {
			JoinSide::Left => Ok(host.state_get_in::<JoinLeft>(group, from_ref(&suffix))?.pop().flatten()),
			JoinSide::Right => {
				Ok(host.state_get_in::<JoinRight>(group, from_ref(&suffix))?.pop().flatten())
			}
		}
	}

	fn scan_rows(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		from: Bound<&Asc<RowNumber>>,
		limit: Option<usize>,
	) -> Result<Vec<(Asc<RowNumber>, EncodedPodRow)>, ValueError> {
		if let Some(rows) = self.held.borrow().get(&group) {
			return Ok(rows
				.range((from.map(|suffix| suffix.0), Bound::Unbounded))
				.take(limit.unwrap_or(usize::MAX))
				.map(|(number, row)| (Asc(*number), row.clone()))
				.collect());
		}
		match self.side {
			JoinSide::Left => host.state_scan_in::<JoinLeft>(group, from, limit),
			JoinSide::Right => host.state_scan_in::<JoinRight>(group, from, limit),
		}
	}

	pub(crate) fn write_rows(
		&self,
		host: &mut dyn HostContext,
		rows: Vec<(GroupId, RowNumber, EncodedPodRow)>,
	) -> Result<(), ValueError> {
		if rows.is_empty() {
			return Ok(());
		}
		{
			let mut held = self.held.borrow_mut();
			for (group, row_number, row) in &rows {
				if let Some(held) = held.get_mut(group) {
					held.insert(*row_number, row.clone());
				}
			}
		}
		let rows = rows
			.into_iter()
			.map(|(group, row_number, row)| {
				let key = match self.side {
					JoinSide::Left => typed_key::<JoinLeft>(group, &Asc(row_number)),
					JoinSide::Right => typed_key::<JoinRight>(group, &Asc(row_number)),
				};
				(key, row)
			})
			.collect();
		host.state_set(rows)
	}

	pub(crate) fn get_row_in(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		row_number: RowNumber,
	) -> Result<Option<EncodedBytes>, ValueError> {
		Ok(self.read_row(host, group, row_number)?.as_ref().map(body_bytes))
	}

	pub(crate) fn held_rows(
		&self,
		host: &mut dyn HostContext,
		rows: &[(GroupId, RowNumber)],
	) -> Result<Vec<bool>, ValueError> {
		let keys = rows
			.iter()
			.map(|(group, number)| match self.side {
				JoinSide::Left => typed_key::<JoinLeft>(*group, &Asc(*number)),
				JoinSide::Right => typed_key::<JoinRight>(*group, &Asc(*number)),
			})
			.collect();
		let batch = host.state_batch(keys)?;
		Ok((0..rows.len()).map(|slot| batch.value(slot).is_some()).collect())
	}

	pub(crate) fn remove_rows(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		row_numbers: &[RowNumber],
	) -> Result<Vec<bool>, ValueError> {
		let suffixes: Vec<Asc<RowNumber>> = row_numbers.iter().copied().map(Asc).collect();
		let batch = match self.side {
			JoinSide::Left => host.state_batch_in::<JoinLeft>(group, &suffixes)?,
			JoinSide::Right => host.state_batch_in::<JoinRight>(group, &suffixes)?,
		};
		let mut counted: HashSet<RowNumber> = HashSet::with_capacity(row_numbers.len());
		let mut removed = Vec::with_capacity(row_numbers.len());
		let mut stored = Vec::new();
		for (slot, number) in row_numbers.iter().enumerate() {
			let held = batch.value(slot).is_some() && counted.insert(*number);
			if held {
				stored.push(*number);
			}
			removed.push(held);
		}
		self.remove_row_in(host, group, &stored)?;
		Ok(removed)
	}

	pub(crate) fn remove_row_in(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		row_numbers: &[RowNumber],
	) -> Result<(), ValueError> {
		if let Some(held) = self.held.borrow_mut().get_mut(&group) {
			for row_number in row_numbers {
				held.remove(row_number);
			}
		}
		let suffixes: Vec<Asc<RowNumber>> = row_numbers.iter().copied().map(Asc).collect();
		match self.side {
			JoinSide::Left => host.state_remove_in::<JoinLeft>(group, &suffixes),
			JoinSide::Right => host.state_remove_in::<JoinRight>(group, &suffixes),
		}
	}

	#[instrument(name = "flow::operator::join::rows_for_key", level = "trace", skip_all, fields(limit = limit))]
	pub(crate) fn rows_for_key(
		&self,
		host: &mut dyn HostContext,
		hash: &Hash128,
		after: Option<&RowNumber>,
		limit: usize,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		self.rows_for_group(host, self.group_of(hash), after, limit)
	}

	pub(crate) fn rows_for_group(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		after: Option<&RowNumber>,
		limit: usize,
	) -> Result<Vec<(RowNumber, EncodedBytes)>, ValueError> {
		let after = after.copied().map(Asc);
		let from = match &after {
			Some(suffix) => Bound::Excluded(suffix),
			None => Bound::Unbounded,
		};
		Ok(self.scan_rows(host, group, from, Some(limit))?
			.into_iter()
			.map(|(suffix, row)| (suffix.0, body_bytes(&row)))
			.collect())
	}

	pub(crate) fn holds_rows(&self, host: &mut dyn HostContext, group: GroupId) -> Result<bool, ValueError> {
		Ok(!self.scan_rows(host, group, Bound::Unbounded, Some(1))?.is_empty())
	}

	pub(crate) fn row_numbers_in(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
	) -> Result<Vec<RowNumber>, ValueError> {
		Ok(self.scan_rows(host, group, Bound::Unbounded, None)?
			.into_iter()
			.map(|(suffix, _)| suffix.0)
			.collect())
	}

	pub(crate) fn contains_key(&self, host: &mut dyn HostContext, hash: &Hash128) -> Result<bool, ValueError> {
		self.holds_rows(host, self.group_of(hash))
	}

	pub(crate) fn shape_number(
		&self,
		host: &mut dyn HostContext,
		shape: &RowShape,
	) -> Result<OperatorShapeNumber, ValueError> {
		let mut next = 0u32;
		loop {
			let key = self.shape_key(OperatorShapeNumber(next));
			match host.row_shape_cache().get(key.as_encoded()) {
				Some(cached) if cached == shape => return Ok(OperatorShapeNumber(next)),
				Some(_) => next = next_shape_number(next)?,
				None => break,
			}
		}
		for (suffix, row) in host.state_scan_in::<JoinSchema>(
			GroupId::ROOT,
			Bound::Included(&JoinShapeKey {
				side: Asc(self.side.tag()),
				number: Asc(u64::from(next)),
			}),
			None,
		)? {
			if suffix.side.0 != self.side.tag() {
				continue;
			}
			let number = stored_shape_number(suffix.number.0)?;
			let stored = decode_shape(&row)?;
			host.row_shape_cache().insert(self.shape_key(number).as_encoded().clone(), stored.clone());
			if &stored == shape {
				return Ok(number);
			}
			next = next.max(next_shape_number(number.0)?);
		}
		let number = OperatorShapeNumber(next);
		let key = self.shape_key(number);
		let row = encode(&shape.fields().to_vec()).map_err(|e| {
			ValueError::from(FlowAsyncError::Encode {
				state: "row shape",
				cause: e.to_string(),
			})
		})?;
		host.state_set(vec![(key.clone(), row)])?;
		host.row_shape_cache().insert(key.as_encoded().clone(), shape.clone());
		Ok(number)
	}

	pub(crate) fn shape_of_number(
		&self,
		host: &mut dyn HostContext,
		number: OperatorShapeNumber,
	) -> Result<Option<RowShape>, ValueError> {
		let key = self.shape_key(number);
		if let Some(cached) = host.row_shape_cache().get(key.as_encoded()).cloned() {
			return Ok(Some(cached));
		}
		let Some(row) = host.state_get(from_ref(&key))?.pop().flatten() else {
			return Ok(None);
		};
		let shape = decode_shape(&row)?;
		host.row_shape_cache().insert(key.as_encoded().clone(), shape.clone());
		Ok(Some(shape))
	}
}

fn decode_shape(row: &EncodedPodRow) -> Result<RowShape, ValueError> {
	let fields = decode_body::<Vec<RowShapeField>>(row).map_err(|e| {
		ValueError::from(FlowAsyncError::Decode {
			state: "row shape",
			cause: e.to_string(),
		})
	})?;
	Ok(RowShape::from_layout(RowFamily::Pod, fields))
}

fn stored_shape_number(number: u64) -> Result<OperatorShapeNumber, ValueError> {
	u32::try_from(number)
		.map(OperatorShapeNumber)
		.map_err(|_| ValueError(Box::new(internal!("Join shape number {} does not fit in u32", number))))
}

fn next_shape_number(number: u32) -> Result<u32, ValueError> {
	number.checked_add(1).ok_or_else(|| ValueError(Box::new(internal!("Join shape numbers are exhausted"))))
}

#[cfg(test)]
mod tests;
