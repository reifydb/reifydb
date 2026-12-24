// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cmp::Ordering, collections::BTreeMap, mem::take, ops::Bound};

use reifydb_codec::{
	key::{
		serializer::KeySerializer,
		sort::SortOrder,
		value::{extend_value_with_direction, read_value_with_direction},
	},
	row::operator::state::{decode, encode},
};
use reifydb_flow::aggregate::SlotKind;
use reifydb_macro::operator_state;
use reifydb_model::{
	internal_err,
	key::{
		operator::{
			keyspace::extremum::{Extremum, ExtremumSuffix},
			state::{
				GroupStateKey, KeyspaceId, OperatorStateKey, group::GroupId, group_key::GroupStateRange,
			},
		},
		typed::direction::{Asc, KeyBytes},
	},
	state::{
		timer::StateStore,
		typed::{SuffixBytes, typed_key},
	},
};
use reifydb_value::{
	error::ValueError,
	value::{Value, value_type::ValueType},
};

use crate::operator::aggregation::accumulator::{AggregateSlot, RowAccumulator};

#[operator_state]
#[derive(Clone, Debug, Default)]
pub struct KeyedExtremum {
	current: Option<Value>,
	n: u64,
	#[serde(skip)]
	deltas: BTreeMap<Value, i64>,
	#[serde(skip)]
	lost: bool,
}

#[operator_state]
#[derive(Clone, Copy, Debug)]
struct ExtremumCount {
	n: u64,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum Extreme {
	Min,
	Max,
}

impl Extreme {
	fn wins(self) -> Ordering {
		match self {
			Extreme::Min => Ordering::Less,
			Extreme::Max => Ordering::Greater,
		}
	}

	fn order(self) -> SortOrder {
		match self {
			Extreme::Min => SortOrder::Asc,
			Extreme::Max => SortOrder::Desc,
		}
	}
}

impl KeyedExtremum {
	pub(crate) fn add(&mut self, extreme: Extreme, value: &Value) {
		self.n += 1;
		*self.deltas.entry(value.clone()).or_insert(0) += 1;
		let takes = match &self.current {
			None => true,
			Some(current) => value.cmp(current) != extreme.wins().reverse(),
		};
		if takes {
			self.current = Some(value.clone());
			self.lost = false;
		}
	}

	pub(crate) fn remove(&mut self, value: &Value) {
		assert!(self.n > 0, "keyed extremum remove of {value} from an empty slot");
		self.n -= 1;
		*self.deltas.entry(value.clone()).or_insert(0) -= 1;
		if self.n == 0 {
			self.current = None;
			self.lost = false;
		} else if self.current.as_ref() == Some(value) {
			self.lost = true;
		}
	}

	pub(crate) fn finalize(&self) -> Value {
		assert!(!self.lost, "keyed extremum finalized while its extremum is lost and not yet settled");
		assert!(self.deltas.is_empty(), "keyed extremum finalized with {} unsettled deltas", self.deltas.len());
		match self.n {
			0 => Value::none(),
			_ => self.current.clone().unwrap_or_else(Value::none),
		}
	}

	fn settle(
		&mut self,
		store: &mut dyn StateStore,
		group: GroupId,
		slot: u8,
		extreme: Extreme,
		declared: Option<&ValueType>,
	) -> Result<(), ValueError> {
		let mut keys = Vec::new();
		let mut deltas = Vec::new();
		for (value, delta) in take(&mut self.deltas) {
			if delta != 0 {
				keys.push(extremum_key(group, slot, &value, extreme)?);
				deltas.push(delta);
			}
		}
		if !keys.is_empty() {
			let found = store.state_get(&keys)?;
			let mut sets = Vec::new();
			let mut removes = Vec::new();
			for ((key, delta), row) in keys.into_iter().zip(deltas).zip(found) {
				let prior = match &row {
					Some(row) => decode::<ExtremumCount>(row)?.n,
					None => 0,
				};
				let Some(next) = prior.checked_add_signed(delta) else {
					return internal_err!(
						"keyed extremum count of slot {slot} would fall below zero ({prior} {delta:+})"
					);
				};
				match next {
					0 => removes.push(key),
					n => sets.push((
						key,
						encode(&ExtremumCount {
							n,
						})?,
					)),
				}
			}
			if !removes.is_empty() {
				store.state_remove(&removes)?;
			}
			if !sets.is_empty() {
				store.state_set(sets)?;
			}
		}
		if self.n == 0 {
			self.current = None;
			self.lost = false;
			return Ok(());
		}
		if self.lost {
			let Some(stale) = self.current.take() else {
				return internal_err!("keyed extremum of slot {slot} is lost without a current value");
			};
			self.current = Some(scan_extremum(store, group, slot, extreme, declared, &stale)?);
			self.lost = false;
		}
		Ok(())
	}
}

fn extremum_key(group: GroupId, slot: u8, value: &Value, extreme: Extreme) -> Result<GroupStateKey, ValueError> {
	let mut serializer = KeySerializer::new();
	extend_value_with_direction(&mut serializer, value, &value.get_type(), extreme.order())?;
	let bytes = serializer.finish().as_bytes().to_vec();
	let Some(value) = KeyBytes::new(bytes) else {
		return internal_err!("keyed extremum keycode of {value} leads with the reserved top byte");
	};
	Ok(typed_key::<Extremum>(
		group,
		&ExtremumSuffix {
			slot: Asc(slot),
			value: Asc(value),
		},
	))
}

fn scan_extremum(
	store: &mut dyn StateStore,
	group: GroupId,
	slot: u8,
	extreme: Extreme,
	declared: Option<&ValueType>,
	stale: &Value,
) -> Result<Value, ValueError> {
	let range = GroupStateRange::Keyspace {
		group,
		keyspace: KeyspaceId::EXTREMUM,
		start: Bound::Included(vec![slot]),
		end: Bound::Included(vec![slot]),
	};
	let Some((key, _)) = store.state_page(range, Some(1))?.into_iter().next() else {
		return internal_err!("keyed extremum of slot {slot} holds values but its keyspace has no row");
	};
	let Some((_, _, suffix)) = OperatorStateKey::decode_inner(key.as_encoded().as_bytes()) else {
		return internal_err!("keyed extremum row of slot {slot} carries no suffix");
	};
	let Some(suffix) = <ExtremumSuffix as SuffixBytes>::from_suffix_bytes(suffix) else {
		return internal_err!("keyed extremum row of slot {slot} carries a suffix that does not decode");
	};
	let found = suffix.slot.0;
	if found != slot {
		return internal_err!("keyed extremum scan of slot {slot} returned a row of slot {found}");
	}
	let mut rest = suffix.value.0.as_bytes();
	let value = read_value_with_direction(&mut rest, &decode_type(declared, stale), extreme.order())?;
	if !rest.is_empty() {
		return internal_err!("keyed extremum row of slot {slot} carries {} bytes after its value", rest.len());
	}
	Ok(value)
}

fn decode_type(declared: Option<&ValueType>, stale: &Value) -> ValueType {
	match (declared, stale) {
		(Some(declared), _) if *declared != ValueType::Any => declared.clone(),
		(_, Value::Decimal(_)) => ValueType::Any,
		(_, stale) => stale.get_type(),
	}
}

impl RowAccumulator {
	pub fn keyed(kinds: &[SlotKind]) -> Self {
		Self {
			slots: kinds.iter().map(|kind| AggregateSlot::keyed(*kind)).collect(),
		}
	}

	pub fn settle(
		&mut self,
		store: &mut dyn StateStore,
		group: GroupId,
		types: &[Option<ValueType>],
	) -> Result<(), ValueError> {
		for (index, slot) in self.slots.iter_mut().enumerate() {
			let (extremum, extreme) = match slot {
				AggregateSlot::KeyedMin(extremum) => (extremum, Extreme::Min),
				AggregateSlot::KeyedMax(extremum) => (extremum, Extreme::Max),
				_ => continue,
			};
			let Ok(slot) = u8::try_from(index) else {
				return internal_err!("keyed extremum slot index {index} does not fit one key byte");
			};
			extremum.settle(store, group, slot, extreme, types.get(index).and_then(Option::as_ref))?;
		}
		Ok(())
	}
}

#[cfg(test)]
mod tests;
