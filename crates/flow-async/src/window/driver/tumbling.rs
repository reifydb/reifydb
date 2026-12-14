// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, fmt::Debug, hash::Hash};

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::StateCodec};
use reifydb_core::{internal_err, key::operator::state::group::GroupId, state::timer::StateStore};
use reifydb_value::{error::ValueError, util::hash::Hash128};

use crate::{
	operator::state::seal::coord::Coord,
	window::{
		accumulator::WindowAccumulator,
		driver::{
			hooks::{WindowEmits, WindowHooks},
			publish::publish,
			route::Routed,
		},
		engine::{EmitKind, WindowReindex, tumbling::TumblingEngine},
		span::WindowAnchor,
	},
};

type Contributions<H> = <<H as WindowHooks>::Accumulator as WindowAccumulator>::Contributions;

pub fn finish_tumbling<H>(
	engine: &mut TumblingEngine<H::Group, H::Coord, H::Accumulator>,
	store: &mut dyn StateStore,
	routed: Routed<H::Group, H::Coord, Contributions<H>>,
	hooks: &mut H,
) -> Result<H::Out, ValueError>
where
	H: WindowHooks,
	H::Group: Clone + Eq + Ord + Hash + Debug + StateCodec,
	H::Coord: WindowAnchor + Hash,
{
	let Routed {
		buckets,
		arrival,
		window_max_coord,
	} = routed;
	let mut identities: HashMap<H::Group, (Hash128, EncodedKey)> = HashMap::new();
	for (group, _) in &arrival {
		if !identities.contains_key(group) {
			identities.insert(group.clone(), hooks.group_identity(group));
		}
	}
	let id_of = |group: &H::Group, start: H::Coord| -> (GroupId, &EncodedKey) {
		let (hash, key) = &identities[group];
		(GroupId::window(*hash, start.to_order()), key)
	};

	let results = engine.apply(
		store,
		buckets,
		&arrival,
		|group, start| {
			let (id, key) = id_of(group, start);
			(id, key.clone())
		},
		|| hooks.new_accumulator(),
	)?;

	let opened = engine.opened().to_vec();
	let mut entries = Vec::with_capacity(opened.len());
	for window in &opened {
		let (group, span) = window;
		let window_start = span.start.to_order();
		if !window_max_coord.contains_key(window) {
			return internal_err!(
				"window {window_start} of group {group:?} has neither a stored nor a routed event time"
			);
		}
		let (id, slot_key) = id_of(group, span.start);
		entries.push(WindowReindex {
			group,
			window_start: span.start,
			id,
			slot_key,
			prior: None,
			new: Some(window_start),
		});
	}
	engine.reindex_windows(store, &entries)?;

	let mut emits = WindowEmits::default();
	for r in results {
		let Some(time) = r.first_time else {
			return internal_err!(
				"a tumbling result for row {:?} of group {:?} carries no first time",
				r.row_number,
				r.group
			);
		};
		let pre = r.prior.as_ref().and_then(|prior| hooks.build(&r.group, r.span, prior));
		let post = match r.kind {
			EmitKind::Remove => None,
			EmitKind::Insert | EmitKind::Update => hooks.build(&r.group, r.span, &r.value),
		};
		publish(&mut emits, r.row_number, time, time, pre, post);
	}
	hooks.emit(emits)
}
