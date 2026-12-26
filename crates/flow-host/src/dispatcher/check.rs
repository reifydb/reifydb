// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, ops::Bound};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_flow_async::operator::host::HostContext;
use reifydb_model::{
	common::OperatorClass,
	error::CoreError,
	interface::catalog::flow::OperatorId,
	internal_err,
	key::operator::{
		keyspace::operator_queue::{OPERATOR_QUEUES, operator_queue_slot},
		state::{
			GroupStateKey, KeyspaceId,
			group::GroupId,
			group_key::GroupStateRange,
			mask::{guest_may_address, is_class_framed_inner},
		},
	},
	state::timer::{TimerKind, TimerMove},
};
use reifydb_value::error::ValueError;

pub(crate) fn class_framed<'k>(
	class: OperatorClass,
	keys: impl IntoIterator<Item = &'k GroupStateKey>,
) -> Result<(), ValueError> {
	for key in keys {
		if !is_class_framed_inner(class, key.as_slice()) {
			return internal_err!(
				"a {class:?} guest state key must name a keyspace its class owns and carry that keyspace's exact suffix width, got {} bytes",
				key.as_slice().len()
			);
		}
	}
	Ok(())
}

pub(crate) fn class_keyspace(class: OperatorClass, keyspace: KeyspaceId) -> Result<(), ValueError> {
	match guest_may_address(class, keyspace) && !keyspace.is_operator_queue() {
		true => Ok(()),
		false => internal_err!("a {class:?} guest may not read keyspace {}", keyspace.name()),
	}
}

pub(crate) fn windowed(class: OperatorClass, call: &str) -> Result<(), ValueError> {
	match class {
		OperatorClass::Windowed => Ok(()),
		class => internal_err!("a {:?} guest may not call {}, only a Windowed guest may", class, call),
	}
}

pub(crate) fn queue_width(class: OperatorClass, queue: KeyspaceId) -> Result<usize, ValueError> {
	let width = match queue.is_operator_queue() && guest_may_address(class, queue) {
		true => operator_queue_slot(queue).and_then(|slot| OPERATOR_QUEUES[slot].width),
		false => None,
	};
	match width {
		Some(width) => Ok(width),
		None => internal_err!("a {class:?} guest may not use operator queue {}", queue.name()),
	}
}

pub(crate) fn queue_keys<'k>(
	class: OperatorClass,
	queue: KeyspaceId,
	keys: impl IntoIterator<Item = &'k EncodedKey>,
) -> Result<(), ValueError> {
	let width = queue_width(class, queue)?;
	for key in keys {
		if key.len() != width {
			return internal_err!(
				"a key of operator queue {} must be {width} bytes, got {}",
				queue.name(),
				key.len()
			);
		}
	}
	Ok(())
}

pub(crate) fn row_number_keys(keys: &[EncodedKey]) -> Result<(), ValueError> {
	match keys.iter().position(|key| key.is_empty()) {
		Some(slot) => internal_err!(
			"a guest row-number batch key at slot {} is empty; an empty key names the group row, remove group rows with remove_row_number_for_group",
			slot
		),
		None => Ok(()),
	}
}

pub(crate) fn no_root(groups: &[GroupId], call: &str) -> Result<(), ValueError> {
	match groups.iter().any(GroupId::is_root) {
		true => internal_err!("{} may not name the root group, it holds the operator's own state", call),
		false => Ok(()),
	}
}

pub(crate) fn guest_timer(class: OperatorClass, kind: TimerKind) -> Result<(), ValueError> {
	match kind {
		TimerKind::CellClose => windowed(class, "arm_timer for a CellClose timer"),
		TimerKind::ForgetPass => Err(CoreError::OperatorTimerKindReserved {
			kind: kind.name(),
		}
		.into()),
		_ => Ok(()),
	}
}

pub(crate) fn cells_queued(host: &mut dyn HostContext) -> Result<(), ValueError> {
	match host.operator_queue_first(KeyspaceId::OPERATOR_QUEUE_CELL_CLOSE, Bound::Unbounded)? {
		Some(_) => Ok(()),
		None => internal_err!("a CellClose timer needs a queued cell, push to the cell close queue first"),
	}
}

pub(crate) fn batched_timers(class: OperatorClass, kind: TimerKind, moves: &[TimerMove]) -> Result<(), ValueError> {
	guest_timer(class, kind)?;
	if kind.is_unique() {
		return Err(CoreError::OperatorTimerKindNotBatched {
			kind: kind.name(),
		}
		.into());
	}
	let moving = || moves.iter().filter(|timer| timer.before != timer.after);
	let mut seen: HashMap<&[u8], usize> = HashMap::new();
	for timer in moving() {
		*seen.entry(timer.key.as_slice()).or_default() += 1;
	}
	match moving().any(|timer| timer.before.is_some() && seen[timer.key.as_slice()] > 1) {
		true => internal_err!("a rearm batch moves one {} timer key twice", kind.name()),
		false => Ok(()),
	}
}

pub(crate) fn is_empty_range(operator: OperatorId, range: &GroupStateRange) -> bool {
	let GroupStateRange::Keyspace {
		start: Bound::Included(_) | Bound::Excluded(_),
		end: Bound::Included(_) | Bound::Excluded(_),
		..
	} = range
	else {
		return false;
	};
	let encoded = range.clone().for_operator(operator).encode();
	match (&encoded.start, &encoded.end) {
		(Bound::Included(start), Bound::Included(end)) => start > end,
		(Bound::Included(start) | Bound::Excluded(start), Bound::Included(end) | Bound::Excluded(end)) => {
			start >= end
		}
		_ => false,
	}
}
