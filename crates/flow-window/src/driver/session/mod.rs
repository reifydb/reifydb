// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashMap, fmt::Debug, hash::Hash, slice::from_ref};

use reifydb_codec::key::encoded::EncodedKey;
use reifydb_model::{
	internal_err,
	key::operator::state::{GroupStateKey, group::GroupId, group_key::IntoGroupStateKey},
	state::timer::{StateStore, TimerMove},
};
use reifydb_value::{error::ValueError, util::hash::Hash128, value::row_number::RowNumber};

use crate::{
	accumulator::Contributions,
	driver::{
		route::{Routed, Routing},
		rows::{WindowColumns, WindowDiff, WindowRows},
	},
	kind::session::open::{Member, OpenSession, OpenSessions},
	meta::{EngineMeta, EngineMetaKey, OpenSessionsState, RowIndexKey, SessionKey, SessionMemberKey, WindowMeta},
	prefetch::Prefetched,
	span::WindowSpan,
	state::seal::{coord::Coord, domain::SealDomain, rule::is_sealed},
	state_access::get_classified,
};

pub(crate) mod finish;
mod pass;

pub enum SessionOp<G, C, X> {
	Admit {
		group: G,
		at: C,
		row: RowNumber,
		contribution: X,
	},
	Retract {
		group: G,
		row: RowNumber,
	},
	Revise {
		row: RowNumber,
		pre: (G, C, X),
		post: (G, C, X),
	},
}

pub struct SessionRows<G, C, X> {
	pub ops: Vec<SessionOp<G, C, X>>,
	pub refused: u64,
}

impl<G: Clone, C: Copy, X: Clone> SessionRows<G, C, X> {
	fn admit(&mut self, columns: &WindowColumns<G, C, X>) {
		for row in 0..columns.len() {
			let Some(at) = columns.coords()[row] else {
				continue;
			};
			let Some(number) = columns.rows()[row] else {
				self.refused += 1;
				continue;
			};
			self.ops.push(SessionOp::Admit {
				group: columns.groups()[row].clone(),
				at,
				row: number,
				contribution: columns.contributions()[row].clone(),
			});
		}
	}

	fn retract(&mut self, rows: &[Option<RowNumber>], groups: &[G]) {
		for (number, group) in rows.iter().zip(groups) {
			let Some(row) = *number else {
				self.refused += 1;
				continue;
			};
			self.ops.push(SessionOp::Retract {
				group: group.clone(),
				row,
			});
		}
	}

	fn update(
		&mut self,
		diff: usize,
		pre: &WindowColumns<G, C, X>,
		post: &WindowColumns<G, C, X>,
	) -> Result<(), ValueError> {
		let number = |columns: &WindowColumns<G, C, X>, row: usize| -> Result<RowNumber, ValueError> {
			match columns.rows()[row] {
				Some(number) => Ok(number),
				None => internal_err!(
					"session update diff {diff} has a row without a row number at batch index {}",
					columns.index()[row]
				),
			}
		};
		let side = |columns: &WindowColumns<G, C, X>, row: usize| -> Option<(G, C, X)> {
			columns.coords()[row]
				.map(|at| (columns.groups()[row].clone(), at, columns.contributions()[row].clone()))
		};
		let (mut p, mut q) = (0, 0);
		while p < pre.len() || q < post.len() {
			let index = match (pre.index().get(p), post.index().get(q)) {
				(Some(&a), Some(&b)) => a.min(b),
				(Some(&a), None) => a,
				(None, Some(&b)) => b,
				(None, None) => break,
			};
			let before = (pre.index().get(p) == Some(&index)).then_some(p);
			let after = (post.index().get(q) == Some(&index)).then_some(q);
			let row = match (before, after) {
				(Some(row), _) => number(pre, row)?,
				(None, Some(row)) => number(post, row)?,
				(None, None) => break,
			};
			let old = before.and_then(|row| side(pre, row));
			let new = after.and_then(|row| side(post, row));
			match (old, new) {
				(Some(pre), Some(post)) => self.ops.push(SessionOp::Revise {
					row,
					pre,
					post,
				}),
				(Some((group, ..)), None) => self.ops.push(SessionOp::Retract {
					group,
					row,
				}),
				(None, Some((group, at, contribution))) => self.ops.push(SessionOp::Admit {
					group,
					at,
					row,
					contribution,
				}),
				(None, None) => {}
			}
			p += usize::from(before.is_some());
			q += usize::from(after.is_some());
		}
		Ok(())
	}
}

pub fn route_session<R>(rows: &mut R) -> Result<SessionRows<R::Group, R::Coord, R::Contribution>, ValueError>
where
	R: WindowRows,
	R::Group: Clone,
	R::Coord: Copy,
	R::Contribution: Clone,
{
	let mut routed = SessionRows {
		ops: Vec::new(),
		refused: 0,
	};
	for diff in 0..rows.diff_count() {
		match rows.diff(diff)? {
			WindowDiff::Insert(post) => routed.admit(&post),
			WindowDiff::Remove(pre) => routed.retract(pre.rows(), pre.groups()),
			WindowDiff::Retract(pre) => routed.retract(pre.rows(), pre.groups()),
			WindowDiff::Update {
				pre,
				post,
			} => routed.update(diff, &pre, &post)?,
		}
	}
	Ok(routed)
}

pub fn session_span<C: Coord>(id: u64) -> WindowSpan<C> {
	WindowSpan::new(C::from_order(id), C::from_order(id + 1))
}

pub fn tracker_key(hash: Hash128) -> EncodedKey {
	EncodedKey::new(hash.0.to_be_bytes())
}

pub fn tracker_hash(key: &[u8]) -> Result<Hash128, ValueError> {
	match <[u8; 16]>::try_from(key) {
		Ok(bytes) => Ok(Hash128(u128::from_be_bytes(bytes))),
		Err(_) => internal_err!("a session tracker timer must be keyed by a 16 byte group hash, got {key:?}"),
	}
}

pub fn earliest_due<C: Coord>(open: &OpenSessions<C>, gap: C::Span) -> Option<u64> {
	open.sessions()
		.iter()
		.map(|session| session.last)
		.min()
		.or(open.sealed_last())
		.map(|last| last.add_span(gap).to_order())
}

pub fn load_open_sessions<C: Coord>(
	store: &mut dyn StateStore,
	hashes: &[Hash128],
	gap: C::Span,
) -> Result<Vec<OpenSessions<C>>, ValueError> {
	let partitions: Vec<GroupId> = hashes.iter().map(|hash| GroupId::hashed(*hash)).collect();
	let states = WindowMeta::new().load_open_sessions_of(store, &partitions)?;
	Ok(states.into_iter().map(|state| open_sessions_of(gap, state)).collect())
}

fn open_sessions_of<C: Coord>(gap: C::Span, state: Option<OpenSessionsState>) -> OpenSessions<C> {
	let Some(state) = state else {
		return OpenSessions::new(gap);
	};
	let sessions = state
		.sessions
		.into_iter()
		.map(|(id, members)| {
			let members: Vec<Member<C>> = members
				.into_iter()
				.map(|(at, row)| Member {
					at: C::from_order(at),
					row: RowNumber(row),
				})
				.collect();
			OpenSession {
				id,
				start: members[0].at,
				last: members[members.len() - 1].at,
				members,
			}
		})
		.collect();
	OpenSessions::resumed(gap, sessions, state.sealed_last.map(C::from_order))
}

pub fn open_sessions_state<C: Coord>(open: &OpenSessions<C>) -> OpenSessionsState {
	OpenSessionsState {
		sessions: open
			.sessions()
			.iter()
			.map(|session| {
				(session.id, session.members.iter().map(|m| (m.at.to_order(), m.row.0)).collect())
			})
			.collect(),
		sealed_last: open.sealed_last().map(|at| at.to_order()),
	}
}

struct GroupSessions<C: Coord> {
	loaded_due: Option<u64>,
	open: OpenSessions<C>,
	closed: bool,
	touched: bool,
}

struct IndexEvent {
	hash: Hash128,
	row: RowNumber,
	session: u64,
	added: bool,
}

pub(crate) struct SessionPass<'a, G, C: Coord, X: Contributions> {
	meta: WindowMeta,
	identities: &'a HashMap<G, (Hash128, EncodedKey)>,
	routing: Routing<G, C, X>,
	groups: HashMap<Hash128, GroupSessions<C>>,
	events: Vec<IndexEvent>,
	first_admitted: C,
	gap: C::Span,
}

pub(crate) struct SessionPassed<G, C: Coord, X> {
	pub routed: Routed<G, C, X>,
	pub moves: Vec<(Hash128, Option<u64>, Option<u64>)>,
	pub saving: Vec<(GroupId, OpenSessionsState)>,
	pub emptied: Vec<GroupId>,
	pub bounds: HashMap<(Hash128, u64), (C, C)>,
}

pub struct Withheld<C> {
	latest: C,
	events: u64,
	rows: HashMap<RowNumber, bool>,
}

pub type WithheldSessions<C> = HashMap<(Hash128, u64), Withheld<C>>;

pub type SealedSessions<G, C> = HashMap<(G, WindowSpan<C>), Withheld<C>>;

pub type GatedMeta<G, C> = HashMap<(G, WindowSpan<C>), Option<EngineMeta>>;

pub fn gate_sessions<G, C, X>(
	store: &mut dyn StateStore,
	routed: &mut Routed<G, C, X>,
	identities: &HashMap<G, (Hash128, EncodedKey)>,
	first_admitted: C,
) -> Result<(GatedMeta<G, C>, SealedSessions<G, C>), ValueError>
where
	G: Clone + Eq + Ord + Hash + Debug,
	C: Coord + Hash,
	X: Contributions,
{
	let id_of = |group: &G, span: &WindowSpan<C>| GroupId::window(identities[group].0, span.start.to_order());
	let mut gated = GatedMeta::new();
	if !routed.buckets.is_empty() {
		let keys = routed
			.buckets
			.keys()
			.map(|(group, span)| (&EngineMetaKey(id_of(group, span))).into_group_state_key())
			.collect();
		let mut prefetched = Prefetched::read(store, keys)?;
		for (group, span) in routed.buckets.keys() {
			let meta = get_classified::<_, EngineMeta>(
				&mut prefetched,
				from_ref(&EngineMetaKey(id_of(group, span))),
			)?
			.remove(0);
			gated.insert((group.clone(), *span), meta);
		}
	}
	let mut sealed = SealedSessions::new();
	for (key, events) in routed.buckets.iter() {
		let prior_last = gated[key].as_ref().map(|meta| meta.last_event_time);
		let batch_last = routed.window_max_coord.get(key).map(|coord| coord.to_order());
		let Some(last) = prior_last.max(batch_last) else {
			continue;
		};
		let latest = C::from_order(last);
		if is_sealed(latest, first_admitted) {
			let withheld = Withheld {
				latest,
				events: events.len() as u64,
				rows: HashMap::new(),
			};
			sealed.insert(key.clone(), withheld);
		}
	}
	if !sealed.is_empty() {
		routed.buckets.retain(|key, _| !sealed.contains_key(key));
		routed.arrival.retain(|key| !sealed.contains_key(key));
	}
	Ok((gated, sealed))
}

pub fn tracker_moves<C: SealDomain>(
	seal_span: C::SealSpan,
	moves: Vec<(Hash128, Option<u64>, Option<u64>)>,
) -> Vec<TimerMove> {
	moves.into_iter()
		.filter_map(|(hash, before, after)| C::seal_move(seal_span, tracker_key(hash), before, after))
		.collect()
}

pub fn forget_trackers<C: Coord>(
	store: &mut dyn StateStore,
	hashes: &[Hash128],
	first_admitted: C,
	gap: C::Span,
) -> Result<Vec<(Hash128, Option<u64>, Option<u64>)>, ValueError> {
	let loaded = load_open_sessions::<C>(store, hashes, gap)?;
	let mut removes: Vec<GroupStateKey> = Vec::new();
	let mut saves = Vec::new();
	let mut moves = Vec::new();
	for (hash, mut open) in hashes.iter().copied().zip(loaded) {
		let partition = GroupId::hashed(hash);
		for closed in open.close(first_admitted) {
			for member in &closed.members {
				removes.push((&SessionMemberKey(GroupId::window(hash, closed.id), member.row))
					.into_group_state_key());
				removes.push((&RowIndexKey(partition, member.row)).into_group_state_key());
			}
		}
		if open.sessions().is_empty() {
			removes.push((&SessionKey(partition)).into_group_state_key());
		} else {
			moves.push((hash, None, earliest_due(&open, gap)));
			saves.push((partition, open_sessions_state(&open)));
		}
	}
	WindowMeta::new().save_open_sessions(store, saves)?;
	if !removes.is_empty() {
		store.state_remove(&removes)?;
	}
	Ok(moves)
}
