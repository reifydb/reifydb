// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::mem::take;

use reifydb_model::internal_err;
use reifydb_value::{error::ValueError, value::row_number::RowNumber};

use crate::state::seal::coord::Coord;

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Member<S> {
	pub at: S,
	pub row: RowNumber,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenSession<S> {
	pub id: u64,
	pub start: S,
	pub last: S,
	pub members: Vec<Member<S>>,
}

impl<S: Coord> OpenSession<S> {
	fn of(id: u64, members: Vec<Member<S>>) -> Self {
		let start = members.first().expect("an open session holds at least one member").at;
		let last = members.last().expect("an open session holds at least one member").at;
		Self {
			id,
			start,
			last,
			members,
		}
	}

	fn reach(&self, at: S, gap: S::Span) -> bool {
		if at < self.start {
			return self.start.span_since(at) < gap;
		}
		if at > self.last {
			return at.span_since(self.last) < gap;
		}
		true
	}
}

fn mint<S: Coord>(start: S, taken: &[OpenSession<S>]) -> u64 {
	let first = start.to_order();
	let is_free = |id: &u64| taken.iter().all(|session| session.id != *id);
	(first..u64::MAX)
		.find(is_free)
		.or_else(|| (0..first).rev().find(is_free))
		.expect("the open sessions of a group cannot take every id")
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Insertion<S> {
	Opened(u64),
	Extended(u64),
	Merged {
		survivor: u64,
		absorbed: Vec<OpenSession<S>>,
	},
	Refused,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Removal<S> {
	Shrunk(u64),
	Split {
		kept: u64,
		moved: OpenSession<S>,
	},
	Emptied(u64),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OpenSessions<S: Coord> {
	gap: S::Span,
	sessions: Vec<OpenSession<S>>,
	sealed_last: Option<S>,
}

impl<S: Coord> OpenSessions<S> {
	pub fn new(gap: S::Span) -> Self {
		Self::resumed(gap, Vec::new(), None)
	}

	pub fn resumed(gap: S::Span, sessions: Vec<OpenSession<S>>, sealed_last: Option<S>) -> Self {
		Self {
			gap,
			sessions,
			sealed_last,
		}
	}

	pub fn sessions(&self) -> &[OpenSession<S>] {
		&self.sessions
	}

	pub fn sealed_last(&self) -> Option<S> {
		self.sealed_last
	}

	pub fn insert(&mut self, at: S, row: RowNumber, first_admitted: S) -> Insertion<S> {
		let reached: Vec<usize> =
			(0..self.sessions.len()).filter(|&index| self.sessions[index].reach(at, self.gap)).collect();
		if self.touches_sealed(at) || (reached.is_empty() && at < first_admitted) {
			return Insertion::Refused;
		}
		let member = Member {
			at,
			row,
		};
		match reached.as_slice() {
			[] => {
				let id = mint(at, &self.sessions);
				self.place(OpenSession::of(id, vec![member]));
				Insertion::Opened(id)
			}
			[index] => {
				let session = &mut self.sessions[*index];
				insert_sorted(&mut session.members, member);
				*session = OpenSession::of(session.id, take(&mut session.members));
				Insertion::Extended(session.id)
			}
			[first, rest @ ..] => {
				let mut absorbed: Vec<OpenSession<S>> = Vec::with_capacity(rest.len());
				for &index in rest.iter().rev() {
					absorbed.push(self.sessions.remove(index));
				}
				absorbed.reverse();
				let survivor = &mut self.sessions[*first];
				let mut members = take(&mut survivor.members);
				for session in &absorbed {
					members.extend(session.members.iter().copied());
				}
				members.push(member);
				members.sort_by_key(|member| member.at);
				*survivor = OpenSession::of(survivor.id, members);
				Insertion::Merged {
					survivor: survivor.id,
					absorbed,
				}
			}
		}
	}

	pub fn remove(&mut self, id: u64, row: RowNumber) -> Result<Option<Removal<S>>, ValueError> {
		let Some(index) = self.sessions.iter().position(|session| session.id == id) else {
			return Ok(None);
		};
		let Some(member_index) = self.sessions[index].members.iter().position(|member| member.row == row)
		else {
			return internal_err!(
				"open session {} has no member row {:?}; the row index and the session members disagree",
				id,
				row
			);
		};
		self.sessions[index].members.remove(member_index);
		if self.sessions[index].members.is_empty() {
			self.sessions.remove(index);
			return Ok(Some(Removal::Emptied(id)));
		}
		let members = take(&mut self.sessions[index].members);
		let split = (1..members.len()).find(|&at| {
			members[at].at > members[at - 1].at && members[at].at.span_since(members[at - 1].at) >= self.gap
		});
		match split {
			None => {
				self.sessions[index] = OpenSession::of(id, members);
				Ok(Some(Removal::Shrunk(id)))
			}
			Some(at) => {
				let mut kept = members;
				let tail = kept.split_off(at);
				self.sessions[index] = OpenSession::of(id, kept);
				let moved = OpenSession::of(mint(tail[0].at, &self.sessions), tail);
				self.place(moved.clone());
				Ok(Some(Removal::Split {
					kept: id,
					moved,
				}))
			}
		}
	}

	pub fn close(&mut self, first_admitted: S) -> Vec<OpenSession<S>> {
		let (closed, open): (Vec<_>, Vec<_>) =
			take(&mut self.sessions).into_iter().partition(|session| session.last < first_admitted);
		self.sessions = open;
		if let Some(last) = closed.iter().map(|session| session.last).max() {
			self.sealed_last = Some(self.sealed_last.map_or(last, |sealed| sealed.max(last)));
		}
		closed
	}

	fn touches_sealed(&self, at: S) -> bool {
		match self.sealed_last {
			Some(sealed) if at >= sealed => at.span_since(sealed) < self.gap,
			Some(_) => true,
			None => false,
		}
	}

	fn place(&mut self, session: OpenSession<S>) {
		let index = self.sessions.partition_point(|existing| existing.start <= session.start);
		self.sessions.insert(index, session);
	}
}

fn insert_sorted<S: Coord>(members: &mut Vec<Member<S>>, member: Member<S>) {
	let index = members.partition_point(|existing| existing.at <= member.at);
	members.insert(index, member);
}

#[cfg(test)]
mod tests;
