// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, HashSet, hash_map::Entry},
	fmt::Debug,
	hash::Hash,
	mem::replace,
};

use reifydb_codec::{key::encoded::EncodedKey, row::operator::state::StateCodec};
use reifydb_model::{
	internal_err,
	key::operator::state::{GroupStateKey, group::GroupId, group_key::IntoGroupStateKey},
	state::timer::StateStore,
};
use reifydb_value::{error::ValueError, util::hash::Hash128, value::row_number::RowNumber};

use crate::{
	accumulator::{AccumulatorEvents, AccumulatorOp, Contributions},
	driver::{
		route::{Routed, Routing},
		session::{
			GroupSessions, IndexEvent, SealedSessions, SessionPass, SessionPassed, WithheldSessions,
			earliest_due, load_open_sessions, open_sessions_state, session_span,
		},
	},
	kind::session::open::{Insertion, Member, OpenSessions, Removal},
	meta::{SessionMemberKey, WindowMeta},
	mint::Mint,
	span::WindowSpan,
	state::seal::{coord::Coord, rule::is_sealed},
};

impl<'a, G, C, X> SessionPass<'a, G, C, X>
where
	G: Clone + Eq + Ord + Hash + Debug,
	C: Coord + Hash,
	X: Contributions,
	X::Item: StateCodec,
{
	pub(crate) fn new(identities: &'a HashMap<G, (Hash128, EncodedKey)>, first_admitted: C, gap: C::Span) -> Self {
		Self {
			meta: WindowMeta::new(),
			identities,
			routing: Routing::sessions(gap),
			groups: HashMap::new(),
			events: Vec::new(),
			first_admitted,
			gap,
		}
	}

	fn hash(&self, group: &G) -> Result<Hash128, ValueError> {
		match self.identities.get(group) {
			Some((hash, _)) => Ok(*hash),
			None => internal_err!("session group {group:?} has no identity"),
		}
	}

	pub(crate) fn load(&mut self, store: &mut dyn StateStore, closed: &HashSet<Hash128>) -> Result<(), ValueError> {
		let mut hashes: Vec<Hash128> = self.identities.values().map(|(hash, _)| *hash).collect();
		hashes.sort();
		hashes.dedup();
		if hashes.is_empty() {
			return Ok(());
		}
		let loaded = load_open_sessions::<C>(store, &hashes, self.gap)?;
		for (hash, open) in hashes.into_iter().zip(loaded) {
			let loaded_due = earliest_due(&open, self.gap);
			self.groups.insert(
				hash,
				GroupSessions {
					loaded_due,
					open,
					closed: closed.contains(&hash),
					touched: false,
				},
			);
		}
		Ok(())
	}

	fn group(&mut self, store: &mut dyn StateStore, hash: Hash128) -> Result<&mut OpenSessions<C>, ValueError> {
		let Some(group) = self.groups.get_mut(&hash) else {
			return internal_err!("session group {hash:?} was not loaded before the batch touched it");
		};
		group.touched = true;
		if !group.closed {
			group.closed = true;
			for closed in group.open.close(self.first_admitted) {
				for member in &closed.members {
					self.meta.drop_session_member(
						store,
						GroupId::window(hash, closed.id),
						member.row,
					)?;
					Mint::new(&mut self.meta).withdraw_membership(
						store,
						GroupId::hashed(hash),
						member.row,
						closed.id,
					)?;
				}
			}
		}
		Ok(&mut group.open)
	}

	pub(crate) fn member_keys(
		&mut self,
		store: &mut dyn StateStore,
		rows: &[(&G, RowNumber)],
	) -> Result<Vec<GroupStateKey>, ValueError> {
		let mut keys = Vec::new();
		for (group, row) in rows {
			let hash = self.hash(group)?;
			for session in Mint::new(&mut self.meta).membership(store, GroupId::hashed(hash), *row)? {
				keys.push((&SessionMemberKey(GroupId::window(hash, session), *row))
					.into_group_state_key());
			}
		}
		Ok(keys)
	}

	pub(crate) fn indexed(
		&mut self,
		store: &mut dyn StateStore,
		group: &G,
		row: RowNumber,
	) -> Result<bool, ValueError> {
		let hash = self.hash(group)?;
		Ok(!Mint::new(&mut self.meta).membership(store, GroupId::hashed(hash), row)?.is_empty())
	}

	fn push(&mut self, op: AccumulatorOp, group: &G, id: u64, at: C, contribution: &X::Item) {
		self.routing.push_span(op, group, at, session_span(id), contribution);
	}

	fn move_members(
		&mut self,
		store: &mut dyn StateStore,
		group: &G,
		hash: Hash128,
		from: u64,
		to: u64,
		members: &[Member<C>],
	) -> Result<(), ValueError> {
		let partition = GroupId::hashed(hash);
		for member in members {
			let item: X::Item =
				self.meta.load_session_member(store, GroupId::window(hash, from), member.row)?;
			self.push(AccumulatorOp::Remove, group, from, member.at, &item);
			self.push(AccumulatorOp::Add, group, to, member.at, &item);
			let mut mint = Mint::new(&mut self.meta);
			mint.withdraw_membership(store, partition, member.row, from)?;
			mint.record_membership(store, partition, member.row, to)?;
			self.meta.drop_session_member(store, GroupId::window(hash, from), member.row)?;
			self.meta.store_session_member(store, GroupId::window(hash, to), member.row, &item)?;
		}
		Ok(())
	}

	pub(crate) fn admit(
		&mut self,
		store: &mut dyn StateStore,
		group: &G,
		at: C,
		row: RowNumber,
		contribution: X::Item,
	) -> Result<bool, ValueError> {
		let hash = self.hash(group)?;
		let first_admitted = self.first_admitted;
		let target = match self.group(store, hash)?.insert(at, row, first_admitted) {
			Insertion::Refused => return Ok(false),
			Insertion::Opened(id) | Insertion::Extended(id) => id,
			Insertion::Merged {
				survivor,
				absorbed,
			} => {
				for session in &absorbed {
					self.move_members(store, group, hash, session.id, survivor, &session.members)?;
				}
				survivor
			}
		};
		Mint::new(&mut self.meta).record_membership(store, GroupId::hashed(hash), row, target)?;
		self.meta.store_session_member(store, GroupId::window(hash, target), row, &contribution)?;
		self.events.push(IndexEvent {
			hash,
			row,
			session: target,
			added: true,
		});
		self.push(AccumulatorOp::Add, group, target, at, &contribution);
		Ok(true)
	}

	pub(crate) fn retract(
		&mut self,
		store: &mut dyn StateStore,
		group: &G,
		row: RowNumber,
	) -> Result<(), ValueError> {
		let hash = self.hash(group)?;
		let partition = GroupId::hashed(hash);
		for session in Mint::new(&mut self.meta).membership(store, partition, row)? {
			let Some(removal) = self.group(store, hash)?.remove(session, row)? else {
				continue;
			};
			let contribution: X::Item =
				self.meta.load_session_member(store, GroupId::window(hash, session), row)?;
			self.routing.retract_span(group, session_span(session), &contribution);
			self.events.push(IndexEvent {
				hash,
				row,
				session,
				added: false,
			});
			self.meta.drop_session_member(store, GroupId::window(hash, session), row)?;
			if let Removal::Split {
				kept,
				moved,
			} = removal
			{
				self.move_members(store, group, hash, kept, moved.id, &moved.members)?;
			}
		}
		Mint::new(&mut self.meta).drop_membership(store, partition, row)
	}

	pub(crate) fn revalue(
		&mut self,
		store: &mut dyn StateStore,
		group: &G,
		at: C,
		row: RowNumber,
		pre: X::Item,
		post: X::Item,
	) -> Result<(), ValueError> {
		let hash = self.hash(group)?;
		for session in Mint::new(&mut self.meta).membership(store, GroupId::hashed(hash), row)? {
			if !self.group(store, hash)?.sessions().iter().any(|open| open.id == session) {
				continue;
			}
			self.push(AccumulatorOp::Remove, group, session, at, &pre);
			self.push(AccumulatorOp::Add, group, session, at, &post);
			self.meta.store_session_member(store, GroupId::window(hash, session), row, &post)?;
		}
		Ok(())
	}

	pub(crate) fn reopen(
		&mut self,
		store: &mut dyn StateStore,
		routed: &mut Routed<G, C, X>,
		withheld: &mut WithheldSessions<C>,
	) -> Result<(), ValueError> {
		if withheld.is_empty() {
			return Ok(());
		}
		let mut gone: HashSet<(G, WindowSpan<C>)> = HashSet::new();
		for (key, events) in routed.buckets.iter_mut() {
			let (hash, id) = (self.hash(&key.0)?, key.1.start.to_order());
			let Entry::Occupied(mut entry) = withheld.entry((hash, id)) else {
				continue;
			};
			let before = entry.get().latest;
			let latest = routed.window_max_coord.get(key).map_or(before, |now| before.max(*now));
			routed.window_max_coord.insert(key.clone(), latest);
			if is_sealed(latest, self.first_admitted) {
				entry.get_mut().latest = latest;
				continue;
			}
			entry.remove();
			let session = self
				.groups
				.get(&hash)
				.and_then(|group| group.open.sessions().iter().find(|session| session.id == id));
			let Some(session) = session else {
				gone.insert(key.clone());
				continue;
			};
			*events = AccumulatorEvents::new();
			for member in &session.members {
				let item: X::Item =
					self.meta.load_session_member(store, GroupId::window(hash, id), member.row)?;
				events.push(AccumulatorOp::Add, item);
			}
		}
		routed.buckets.retain(|key, _| !gone.contains(key));
		routed.arrival.retain(|key| !gone.contains(key));
		Ok(())
	}

	pub(crate) fn withhold(
		&self,
		sealed: SealedSessions<G, C>,
		withheld: &mut WithheldSessions<C>,
	) -> Result<(), ValueError> {
		for ((group, span), now) in sealed {
			let key = (self.hash(&group)?, span.start.to_order());
			match withheld.entry(key) {
				Entry::Occupied(mut before) => before.get_mut().events += now.events,
				Entry::Vacant(slot) => {
					slot.insert(now);
				}
			}
		}
		if !withheld.is_empty() {
			for event in &self.events {
				if let Some(session) = withheld.get_mut(&(event.hash, event.session)) {
					session.rows.entry(event.row).or_insert(event.added);
				}
			}
		}
		Ok(())
	}

	pub(crate) fn withdraw(
		&mut self,
		store: &mut dyn StateStore,
		withheld: &mut WithheldSessions<C>,
	) -> Result<u64, ValueError> {
		let mut dropped = 0;
		for ((hash, id), session) in withheld.drain() {
			dropped += session.events;
			for (row, _) in session.rows.into_iter().filter(|(_, added)| *added) {
				Mint::new(&mut self.meta).withdraw_membership(store, GroupId::hashed(hash), row, id)?;
				self.meta.drop_session_member(store, GroupId::window(hash, id), row)?;
			}
		}
		Ok(dropped)
	}

	pub(crate) fn touched(&self) -> impl Iterator<Item = Hash128> + '_ {
		self.groups.iter().filter(|(_, group)| group.touched).map(|(hash, _)| *hash)
	}

	pub(crate) fn take_routed(&mut self) -> Routed<G, C, X> {
		replace(&mut self.routing, Routing::sessions(self.gap)).finish()
	}

	pub(crate) fn finish(self, routed: Routed<G, C, X>) -> SessionPassed<G, C, X> {
		let mut passed = SessionPassed {
			routed,
			moves: Vec::with_capacity(self.groups.len()),
			saving: Vec::with_capacity(self.groups.len()),
			emptied: Vec::new(),
			bounds: HashMap::new(),
		};
		for (hash, group) in self.groups.iter().filter(|(_, group)| group.touched) {
			for session in group.open.sessions() {
				passed.bounds.insert((*hash, session.id), (session.start, session.last));
			}
			let partition = GroupId::hashed(*hash);
			if group.open.sessions().is_empty() && group.open.sealed_last().is_none() {
				passed.emptied.push(partition);
			} else {
				passed.saving.push((partition, open_sessions_state(&group.open)));
			}
			passed.moves.push((*hash, group.loaded_due, earliest_due(&group.open, self.gap)));
		}
		passed
	}
}
