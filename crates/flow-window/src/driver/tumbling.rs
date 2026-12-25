// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{fmt::Debug, hash::Hash};

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::StateCodec};
use reifydb_model::{internal_err, key::operator::state::group::GroupId, state::timer::StateStore};
use reifydb_value::{error::ValueError, util::hash::Hash128};

use crate::{
	accumulator::WindowAccumulator,
	driver::{
		hooks::{WindowEmits, WindowHooks},
		publish::publish,
	},
	engine::{
		EmitKind,
		tumbling::{
			ResolvedSlot, RoutedWindows, TumblingEngine,
			stage::{Fold, PlainFold, Stage},
		},
	},
	span::{WindowAnchor, WindowSpan},
};

type Contributions<H> = <<H as WindowHooks>::Accumulator as WindowAccumulator>::Contributions;

pub fn finish_tumbling<H>(
	engine: &mut TumblingEngine<H::Group, H::Coord, H::Accumulator>,
	store: &mut dyn StateStore,
	routed: RoutedWindows<H::Group, H::Coord, Contributions<H>>,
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
	routed: RoutedWindows<G, C, A::Contributions>,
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
	let RoutedWindows {
		windows,
	} = routed;
	let resolved: Vec<ResolvedSlot> = windows
		.iter()
		.map(|window| {
			let (hash, key) = identity(&window.group);
			ResolvedSlot {
				group: GroupId::window(hash, window.span.start.to_order()),
				key,
			}
		})
		.collect();

	let results = engine.apply_resolved(store, &windows, &resolved, fold)?;

	let mut entries = Vec::with_capacity(engine.opened().len());
	for &at in engine.opened() {
		let window = &windows[at];
		let window_start = window.span.start.to_order();
		if window.latest.is_none() {
			return internal_err!(
				"window {window_start} of group {:?} has neither a stored nor a routed event time",
				window.group
			);
		}
		entries.push((window_start, resolved[at].group));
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
