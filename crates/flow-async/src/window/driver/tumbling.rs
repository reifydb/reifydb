// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, fmt::Debug, hash::Hash};

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::StateCodec};
use reifydb_model::{internal_err, key::operator::state::group::GroupId, state::timer::StateStore};
use reifydb_value::{error::ValueError, util::hash::Hash128};

use crate::window::{
	accumulator::WindowAccumulator,
	driver::{
		hooks::{WindowEmits, WindowHooks},
		publish::publish,
		route::Routed,
	},
	engine::{
		EmitKind,
		tumbling::{
			TumblingEngine,
			stage::{Fold, PlainFold, Stage},
		},
	},
	span::{WindowAnchor, WindowSpan},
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
	let emits = {
		let hooks = &*hooks;
		finish_staged(
			engine,
			store,
			routed,
			|group| hooks.group_identity(group),
			&PlainFold::new(|| hooks.new_accumulator()),
			|group, span, value| hooks.build(group, span, value),
		)?
	};
	hooks.emit(emits)
}

pub fn finish_staged<G, C, A, St, F, Row>(
	engine: &mut TumblingEngine<G, C, A, St>,
	store: &mut dyn StateStore,
	routed: Routed<G, C, A::Contributions>,
	identity: impl Fn(&G) -> (Hash128, EncodedKey),
	fold: &F,
	row: impl Fn(&G, WindowSpan<C>, &F::Output) -> Option<Row>,
) -> Result<WindowEmits<Row>, ValueError>
where
	G: Clone + Eq + Ord + Hash + Debug + StateCodec,
	C: WindowAnchor + Hash,
	A: WindowAccumulator,
	St: Stage,
	F: Fold<G, C, A, St>,
{
	let Routed {
		buckets,
		arrival,
		window_max_coord,
	} = routed;
	let mut identities: HashMap<G, (Hash128, EncodedKey)> = HashMap::new();
	for (group, _) in &arrival {
		if !identities.contains_key(group) {
			identities.insert(group.clone(), identity(group));
		}
	}
	let id_of = |group: &G, start: C| -> (GroupId, &EncodedKey) {
		let (hash, key) = &identities[group];
		(GroupId::window(*hash, start.to_order()), key)
	};

	let results = engine.apply_with(
		store,
		buckets,
		&arrival,
		|group, start| {
			let (id, key) = id_of(group, start);
			(id, key.clone())
		},
		fold,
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
		entries.push((window_start, id_of(group, span.start).0));
	}
	engine.index_opened(store, &entries)?;

	let mut emits = WindowEmits::default();
	for r in results {
		let Some(time) = r.first_time else {
			return internal_err!(
				"a tumbling result for row {:?} of group {:?} carries no first time",
				r.row_number,
				r.group
			);
		};
		let (pre, post) = match r.kind {
			EmitKind::Remove => (row(&r.group, r.span, &r.value), None),
			EmitKind::Insert | EmitKind::Update => (
				r.prior.as_ref().and_then(|prior| row(&r.group, r.span, prior)),
				row(&r.group, r.span, &r.value),
			),
		};
		publish(&mut emits, r.row_number, time, time, pre, post);
	}
	Ok(emits)
}
