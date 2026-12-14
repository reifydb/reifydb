// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::{
	interface::catalog::flow::OperatorId,
	metrics::heap::DropCounts,
	operator_with::{ApplyWith, Windows},
	state::timer::split_member_timer_key,
};
use reifydb_flow_async::window::driver::store::WindowStore;

use crate::{
	error::SdkError,
	flow::operator::{
		context::{GuestContext, Target},
		timer::Timer,
		windowed::{guest_as_host::GuestAsHost, member_store::MemberStore},
	},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum Scope {
	Node,
	Member {
		state: OperatorId,
		index: u8,
	},
}

impl Scope {
	pub(crate) fn state(&self, node: OperatorId) -> OperatorId {
		match *self {
			Scope::Node => node,
			Scope::Member {
				state,
				..
			} => state,
		}
	}

	pub(crate) fn target(&self) -> Target {
		match *self {
			Scope::Node => Target::All,
			Scope::Member {
				index,
				..
			} => Target::Member(index),
		}
	}

	pub(crate) fn store<C: GuestContext, R>(&self, ctx: &mut C, call: impl FnOnce(&mut dyn WindowStore) -> R) -> R {
		match *self {
			Scope::Node => call(&mut GuestAsHost(ctx)),
			Scope::Member {
				state,
				index,
			} => call(&mut MemberStore::new(ctx, state, index)),
		}
	}

	fn owned<'t>(&self, timer: &Timer<'t>) -> Option<Timer<'t>> {
		let key = match *self {
			Scope::Node => timer.key,
			Scope::Member {
				index,
				..
			} => split_member_timer_key(timer.key).filter(|(member, _)| *member == index)?.1,
		};
		Some(Timer {
			due: timer.due,
			kind: timer.kind,
			key,
		})
	}
}

pub(crate) fn member_windows(operator: &str, with: &ApplyWith) -> Result<Vec<(Scope, ApplyWith)>, SdkError> {
	let Windows::Members(members) = &with.windows else {
		return Ok(vec![(Scope::Node, with.clone())]);
	};
	if members.is_empty() {
		return Err(SdkError::OperatorError(format!(
			"{operator}: a member list holds no member, a member list takes at least one tumbling window"
		)));
	}
	members.iter()
		.enumerate()
		.map(|(position, member)| {
			if member.window.name() != "tumbling" {
				return Err(SdkError::OperatorError(format!(
					"{operator}: member {position} holds a {} window, a member list takes tumbling windows \
					 only",
					member.window.name()
				)));
			}
			let Ok(index) = u8::try_from(position) else {
				return Err(SdkError::OperatorError(format!(
					"{operator}: member {position} is past the {} members one node can hold",
					usize::from(u8::MAX) + 1
				)));
			};
			let scope = Scope::Member {
				state: member.state,
				index,
			};
			let single = ApplyWith {
				windows: Windows::Single(member.window.clone(), member.immutable),
				drop: with.drop,
				forget: with.forget,
			};
			Ok((scope, single))
		})
		.collect()
}

pub(crate) fn fired_member<'m, 't, M>(
	operator: &str,
	members: &'m mut [M],
	scope: impl Fn(&M) -> Scope,
	timer: &Timer<'t>,
) -> Result<(&'m mut M, Timer<'t>), SdkError> {
	for member in members {
		if let Some(timer) = scope(member).owned(timer) {
			return Ok((member, timer));
		}
	}
	Err(SdkError::OperatorError(format!(
		"{operator}: a {:?} timer fired under key {:?}, which names none of its members",
		timer.kind, timer.key
	)))
}

pub(crate) fn total_drops(drops: impl Iterator<Item = DropCounts>) -> DropCounts {
	drops.reduce(|total, next| DropCounts {
		inserts_past_seal: sum(total.inserts_past_seal, next.inserts_past_seal),
		updates_past_seal: sum(total.updates_past_seal, next.updates_past_seal),
		removes_past_seal: sum(total.removes_past_seal, next.removes_past_seal),
		rows_in_sealed_windows: sum(total.rows_in_sealed_windows, next.rows_in_sealed_windows),
		changes_past_immutable: sum(total.changes_past_immutable, next.changes_past_immutable),
		refused_session_rows: sum(total.refused_session_rows, next.refused_session_rows),
		removes_of_forgotten_distinct: sum(
			total.removes_of_forgotten_distinct,
			next.removes_of_forgotten_distinct,
		),
	})
	.unwrap_or_default()
}

fn sum(total: Option<u64>, next: Option<u64>) -> Option<u64> {
	match (total, next) {
		(None, None) => None,
		(total, next) => Some(total.unwrap_or(0) + next.unwrap_or(0)),
	}
}
