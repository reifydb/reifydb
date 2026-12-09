// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, ops::Bound, slice::from_ref};

use reifydb_codec::row::{
	bytes::EncodedBytes,
	operator::state::{decode_body, encode},
	pod::EncodedPodRow,
	shape::{RowFamily, RowShape, RowShapeField, fingerprint::RowShapeFingerprint},
};
use reifydb_core::{
	key::{
		operator::{
			keyspace::join::{JoinLeft, JoinRight, JoinSchema, JoinSchemaKey},
			state::{GroupStateKey, group::GroupId},
		},
		typed::direction::Asc,
	},
	state::typed::{TypedStateStore, typed_key},
};
use reifydb_value::{
	error::ValueError,
	util::{cowvec::CowVec, hash::Hash128},
	value::{row_number::RowNumber, value_type::ValueType},
};
use tracing::instrument;

use super::state::JoinSide;
use crate::{error::FlowAsyncError, operator::host::HostContext};

pub(crate) fn body_bytes(row: &EncodedPodRow) -> EncodedBytes {
	EncodedBytes(CowVec::new(row.body().to_vec()))
}

pub(crate) struct Store {
	side: JoinSide,
	enums: Vec<(String, ValueType)>,
}

impl Store {
	pub(crate) fn new(side: JoinSide, enums: Vec<(String, ValueType)>) -> Self {
		Self {
			side,
			enums,
		}
	}

	pub(crate) fn enum_type(&self, name: &str) -> Option<&ValueType> {
		self.enums.iter().find(|(column, _)| column == name).map(|(_, value_type)| value_type)
	}

	pub(crate) fn side(&self) -> JoinSide {
		self.side
	}

	pub(crate) fn group_of(&self, hash: &Hash128) -> GroupId {
		GroupId::hashed(*hash)
	}

	fn schema_key(&self, fingerprint: RowShapeFingerprint) -> GroupStateKey {
		typed_key::<JoinSchema>(
			GroupId::ROOT,
			&JoinSchemaKey {
				side: Asc(self.side.tag()),
				fingerprint: Asc(fingerprint),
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

	pub(crate) fn get_row_shape(
		&self,
		host: &mut dyn HostContext,
		fingerprint: RowShapeFingerprint,
	) -> Result<Option<RowShape>, ValueError> {
		let key = self.schema_key(fingerprint);
		if let Some(cached) = host.row_shape_cache().get(key.as_encoded()).cloned() {
			return Ok(Some(cached));
		}
		match host.state_get(from_ref(&key))?.pop().flatten() {
			Some(row) => {
				if row.is_empty() {
					return Ok(None);
				}
				let fields: Vec<RowShapeField> =
					decode_body::<Vec<RowShapeField>>(&row).map_err(|e| {
						ValueError::from(FlowAsyncError::Decode {
							state: "row shape",
							cause: e.to_string(),
						})
					})?;
				let shape = RowShape::new(RowFamily::Pod, fields);
				host.row_shape_cache().insert(key.as_encoded().clone(), shape.clone());
				Ok(Some(shape))
			}
			None => Ok(None),
		}
	}

	pub(crate) fn set_row_shape(&self, host: &mut dyn HostContext, shape: &RowShape) -> Result<(), ValueError> {
		let key = self.schema_key(shape.fingerprint());
		if host.row_shape_cache().contains_key(key.as_encoded()) {
			return Ok(());
		}
		if host.state_get(from_ref(&key))?.pop().flatten().is_some() {
			host.row_shape_cache().insert(key.as_encoded().clone(), shape.clone());
			return Ok(());
		}
		let row = encode(&shape.fields().to_vec()).map_err(|e| {
			ValueError::from(FlowAsyncError::Encode {
				state: "row shape",
				cause: e.to_string(),
			})
		})?;
		host.state_set(vec![(key.clone(), row)])?;
		host.row_shape_cache().insert(key.as_encoded().clone(), shape.clone());
		Ok(())
	}
}

#[cfg(test)]
mod tests;
