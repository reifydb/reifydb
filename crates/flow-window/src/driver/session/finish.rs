// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, fmt::Debug, hash::Hash, slice::from_ref};

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::StateCodec};
use reifydb_model::{
	internal_err,
	key::operator::state::{GroupStateKey, group::GroupId, group_key::IntoGroupStateKey},
	state::timer::StateStore,
};
use reifydb_value::{error::ValueError, util::hash::Hash128};
use rustc_hash::FxHashMap;

use crate::{
	accumulator::{Contributions, WindowAccumulator},
	driver::{
		hooks::{WindowEmits, WindowHooks},
		publish::publish,
	},
	engine::{
		EmitKind, WindowReindex,
		tumbling::{RoutedWindows, TumblingEngine},
	},
	meta::{EngineMeta, EngineMetaKey, SessionKey, SessionState},
	prefetch::Prefetched,
	span::{WindowAnchor, WindowSpan},
	state::seal::coord::Coord,
	state_access::{get_classified, remove, set},
};

type Item<H> = <<<H as WindowHooks>::Accumulator as WindowAccumulator>::Contributions as Contributions>::Item;

#[allow(clippy::too_many_arguments)]
pub fn finish_session<H>(
	engine: &mut TumblingEngine<H::Group, H::Coord, H::Accumulator>,
	store: &mut dyn StateStore,
	routed: RoutedWindows<H::Group, H::Coord, <H::Accumulator as WindowAccumulator>::Contributions>,
	metas: &[Option<EngineMeta>],
	bounds: &HashMap<(Hash128, u64), (H::Coord, H::Coord)>,
	identities: &HashMap<H::Group, (Hash128, EncodedKey)>,
	gap: <H::Coord as Coord>::Span,
	hooks: &mut H,
) -> Result<H::Out, ValueError>
where
	H: WindowHooks,
	H::Group: Clone + Eq + Ord + Hash + Debug + StateCodec,
	H::Coord: WindowAnchor + Hash,
	Item<H>: StateCodec,
{
	let RoutedWindows {
		windows,
	} = routed;
	let id_of = |group: &H::Group, start: H::Coord| GroupId::window(identities[group].0, start.to_order());
	let results = engine.apply(
		store,
		&windows,
		|group, start| (id_of(group, start), identities[group].1.clone()),
		|| hooks.new_accumulator(),
	)?;
	let keys: Vec<GroupStateKey> =
		results.iter().map(|r| (&SessionKey(id_of(&r.group, r.span.start))).into_group_state_key()).collect();
	let gone = |group: &H::Group, start: u64| !bounds.contains_key(&(identities[group].0, start));
	let places: FxHashMap<(&H::Group, WindowSpan<H::Coord>), usize> =
		windows.iter().enumerate().map(|(at, window)| ((&window.group, window.span), at)).collect();
	let prior_of = |at: usize| metas[at].as_ref().map(|meta| meta.last_event_time);
	let latest_of = |at: usize| windows[at].latest.map(|latest| latest.to_order());
	let mut published = vec![false; windows.len()];
	let mut prefetched = Prefetched::read(store, keys)?;
	let mut reindexed = Vec::with_capacity(windows.len());
	let mut spans = Vec::with_capacity(results.len());
	for r in &results {
		let id = id_of(&r.group, r.span.start);
		let window_start = r.span.start.to_order();
		let Some(&at) = places.get(&(&r.group, r.span)) else {
			return internal_err!(
				"session {window_start} of group {:?} was published but never routed",
				r.group
			);
		};
		published[at] = true;
		let prior_last = prior_of(at);
		match r.kind {
			EmitKind::Remove => {
				if gone(&r.group, window_start) {
					reindexed.push(WindowReindex {
						group: &r.group,
						window_start: r.span.start,
						id,
						prior: prior_last,
						new: None,
					});
				}
			}
			EmitKind::Insert | EmitKind::Update => {
				let last_event_time = prior_last.max(latest_of(at));
				reindexed.push(WindowReindex {
					group: &r.group,
					window_start: r.span.start,
					id,
					prior: prior_last,
					new: last_event_time,
				});
				let Some(last_event_time) = last_event_time else {
					return internal_err!(
						"session {window_start} of group {:?} has neither a stored nor a routed event time",
						r.group
					);
				};
				set(
					&mut prefetched,
					vec![(
						EngineMetaKey(id),
						EngineMeta {
							last_event_time,
						},
					)],
				)?;
			}
		}
		let stored = get_classified::<_, SessionState>(&mut prefetched, from_ref(&SessionKey(id)))?.remove(0);
		let before = stored.map(|state| {
			(H::Coord::from_order(state.session_start), H::Coord::from_order(state.last_event_time))
		});
		let now = bounds.get(&(identities[&r.group].0, window_start)).copied().or(before);
		let pre = match r.kind {
			EmitKind::Insert => now,
			EmitKind::Update | EmitKind::Remove => before,
		};
		let (Some(pre), Some(now)) = (pre, now) else {
			return internal_err!(
				"session {window_start} of group {:?} published with no bounds record",
				r.group
			);
		};
		let Some(first_time) = now.0.as_time() else {
			return internal_err!(
				"session {window_start} of group {:?} starts at a coordinate with no time",
				r.group
			);
		};
		match r.kind {
			EmitKind::Remove => remove(&mut prefetched, from_ref(&SessionKey(id)))?,
			EmitKind::Insert | EmitKind::Update => set(
				&mut prefetched,
				vec![(
					SessionKey(id),
					SessionState {
						session_id: window_start,
						last_event_time: now.1.to_order(),
						session_start: now.0.to_order(),
						first_time,
					},
				)],
			)?,
		}
		let span = |(start, last): (H::Coord, H::Coord)| WindowSpan {
			start,
			end: last.add_span(gap),
		};
		spans.push((span(pre), span(now)));
	}
	for (at, window) in windows.iter().enumerate().filter(|(at, _)| !published[*at]) {
		let group = &window.group;
		let id = id_of(group, window.span.start);
		let window_start = window.span.start.to_order();
		let prior_last = prior_of(at);
		let last_event_time = prior_last.max(latest_of(at));
		reindexed.push(WindowReindex {
			group,
			window_start: window.span.start,
			id,
			prior: prior_last,
			new: match gone(group, window_start) {
				true => None,
				false => last_event_time,
			},
		});
		let Some(last_event_time) = last_event_time else {
			return internal_err!(
				"session {window_start} of group {group:?} has neither a stored nor a routed event time"
			);
		};
		set(
			&mut prefetched,
			vec![(
				EngineMetaKey(id),
				EngineMeta {
					last_event_time,
				},
			)],
		)?;
	}
	engine.reindex_windows(&mut prefetched, &reindexed)?;
	prefetched.write()?;

	let mut emits = WindowEmits::default();
	for (r, (pre_span, now_span)) in results.into_iter().zip(spans) {
		let Some(pre_time) = pre_span.start.as_time() else {
			return internal_err!(
				"session of group {:?} was published at a coordinate with no time",
				r.group
			);
		};
		let Some(post_time) = now_span.start.as_time() else {
			return internal_err!("session of group {:?} starts at a coordinate with no time", r.group);
		};
		let pre = r.prior.as_ref().and_then(|prior| hooks.build(&r.group, pre_span, prior));
		let post = match r.kind {
			EmitKind::Remove => None,
			EmitKind::Insert | EmitKind::Update => hooks.build(&r.group, now_span, &r.value),
		};
		publish(&mut emits, r.row_number, pre_time, post_time, pre, post);
	}
	hooks.emit(emits)
}
