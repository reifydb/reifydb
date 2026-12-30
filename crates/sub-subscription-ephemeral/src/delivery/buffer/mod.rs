// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet, HashMap, HashSet},
	mem,
	sync::Arc,
};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::interface::{
	catalog::ephemeral_subscription::EphemeralSubscriptionRows,
	change::{Change, Diff},
};
use reifydb_transaction_api::{
	multi::lease::VersionLeaseGuard,
	staged::{StagedBatch, StagedCommit},
};
use reifydb_value::value::{
	change_op::ChangeOp,
	datetime::DateTime,
	ephemeral_subscription::{hydrate_rows::HydrateRows, rows_max::RowsMax},
	row_number::RowNumber,
};

#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct CommitRows {
	pub created: HashSet<RowNumber>,
	pub deleted: HashSet<RowNumber>,
}

impl CommitRows {
	pub fn of(change: &Change) -> Self {
		let mut commit = Self::default();
		for diff in change.diffs.iter() {
			match diff {
				Diff::Insert {
					post,
					..
				} => commit.created.extend(post.iter().map(|row| row.row_number(0))),
				Diff::Remove {
					pre,
					..
				} => commit.deleted.extend(pre.iter().map(|row| row.row_number(0))),
				Diff::Update {
					..
				} => {}
			}
		}
		commit
	}
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub struct HeldAge {
	pub time: Option<DateTime>,
	pub row: RowNumber,
}

#[derive(Debug, Clone)]
pub struct HeldRow {
	pub age: HeldAge,
	pub layout: Arc<RowLayout>,
	pub row: Row,
}

#[derive(Debug, Clone)]
pub enum RowsEvent {
	Appeared(HeldRow),
	Changed(HeldRow),
	Vanished(HeldRow),
}

#[derive(Debug)]
pub struct SubscriptionBuffer {
	commit: CommitRows,
	version: Option<VersionLeaseGuard>,
	held: Held,
}

#[derive(Debug)]
enum Held {
	Starting(StartRows),
	Limited(LimitedRows),
	Unlimited(HashSet<RowNumber>),
}

#[derive(Debug)]
struct StartRows {
	hydrate: HydrateRows,
	rows_max: RowsMax,
	arrived: BTreeMap<u64, HeldRow>,
	by_row: HashMap<RowNumber, u64>,
}

#[derive(Debug)]
struct LimitedRows {
	rows_max: RowsMax,
	rows: HashMap<RowNumber, HeldRow>,
	by_age: BTreeSet<HeldAge>,
}

impl SubscriptionBuffer {
	pub fn new(rows: EphemeralSubscriptionRows) -> Self {
		let held = match (rows.start_rows(), rows.held_max()) {
			(Some(hydrate), Some(rows_max)) => Held::Starting(StartRows {
				hydrate,
				rows_max,
				arrived: BTreeMap::new(),
				by_row: HashMap::new(),
			}),
			(_, Some(rows_max)) => Held::Limited(LimitedRows::new(rows_max)),
			(_, None) => Held::Unlimited(HashSet::new()),
		};
		Self {
			commit: CommitRows::default(),
			version: None,
			held,
		}
	}

	pub fn begin_commit(&mut self, commit: CommitRows) {
		self.commit = commit;
	}

	pub fn hold_version(&mut self, lease: VersionLeaseGuard) {
		self.version = Some(lease);
	}

	pub fn release_version(&mut self) {
		self.version = None;
	}

	pub fn apply(&mut self, events: Vec<RowsEvent>) -> StagedCommit {
		let staged = match &mut self.held {
			Held::Starting(start) => {
				start.apply(events);
				StagedCommit::new()
			}
			Held::Limited(limited) => limited.apply(&self.commit, events),
			Held::Unlimited(held) => follow(held, events),
		};
		self.at_version(staged)
	}

	fn at_version(&self, mut commit: StagedCommit) -> StagedCommit {
		for batch in &mut commit {
			batch.lease = self.version.clone();
		}
		commit
	}

	pub fn start_is_full(&self) -> bool {
		match &self.held {
			Held::Starting(start) => start.arrived.len() as u64 >= start.hydrate.rows(),
			Held::Limited(_) | Held::Unlimited(_) => true,
		}
	}

	pub fn finish_start(&mut self) -> StagedCommit {
		let Held::Starting(start) = &mut self.held else {
			return StagedCommit::new();
		};
		let mut limited = LimitedRows::new(start.rows_max);
		let mut commit = StagedCommit::new();
		let rows = usize::try_from(start.hydrate.rows()).unwrap_or(usize::MAX);
		for row in mem::take(&mut start.arrived).into_values().take(rows) {
			stage(&mut commit, ChangeOp::Enter, &row);
			limited.hold(row);
		}
		self.held = Held::Limited(limited);
		self.at_version(commit)
	}

	pub fn held(&self) -> usize {
		match &self.held {
			Held::Starting(start) => start.arrived.len(),
			Held::Limited(limited) => limited.rows.len(),
			Held::Unlimited(held) => held.len(),
		}
	}
}

impl StartRows {
	fn apply(&mut self, events: Vec<RowsEvent>) {
		for event in events {
			match event {
				RowsEvent::Appeared(row) | RowsEvent::Changed(row) => {
					let next = self.arrived.last_key_value().map_or(0, |(at, _)| at + 1);
					let at = *self.by_row.entry(row.age.row).or_insert(next);
					self.arrived.insert(at, row);
				}
				RowsEvent::Vanished(row) => {
					if let Some(at) = self.by_row.remove(&row.age.row) {
						self.arrived.remove(&at);
					}
				}
			}
		}
	}
}

impl LimitedRows {
	fn new(rows_max: RowsMax) -> Self {
		Self {
			rows_max,
			rows: HashMap::new(),
			by_age: BTreeSet::new(),
		}
	}

	fn hold(&mut self, row: HeldRow) {
		self.by_age.insert(row.age);
		if let Some(replaced) = self.rows.insert(row.age.row, row.clone())
			&& replaced.age != row.age
		{
			self.by_age.remove(&replaced.age);
		}
	}

	fn drop_row(&mut self, number: RowNumber) -> Option<HeldRow> {
		let row = self.rows.remove(&number)?;
		self.by_age.remove(&row.age);
		Some(row)
	}

	fn apply(&mut self, commit: &CommitRows, events: Vec<RowsEvent>) -> StagedCommit {
		let mut staged = StagedCommit::new();
		let mut updates = StagedCommit::new();
		let mut arriving: Vec<HeldRow> = Vec::new();
		for event in events {
			match event {
				RowsEvent::Vanished(row) => {
					let number = row.age.row;
					if let Some(row) = self.drop_row(number) {
						let op = match commit.deleted.contains(&number) {
							true => ChangeOp::Remove,
							false => ChangeOp::Leave,
						};
						stage(&mut staged, op, &row);
					}
				}
				RowsEvent::Appeared(row) | RowsEvent::Changed(row) => {
					if self.rows.contains_key(&row.age.row) {
						stage(&mut updates, ChangeOp::Update, &row);
						self.hold(row);
					} else {
						arriving.push(row);
					}
				}
			}
		}
		staged.append(&mut updates);
		arriving.sort_unstable_by_key(|row| row.age);
		self.admit(commit, arriving, &mut staged);
		staged
	}

	fn admit(&mut self, commit: &CommitRows, arriving: Vec<HeldRow>, staged: &mut StagedCommit) {
		let mut leaving = StagedCommit::new();
		let mut coming = StagedCommit::new();
		let mut chunk: HashSet<RowNumber> = HashSet::new();
		for row in arriving {
			if self.rows.len() as u64 >= self.rows_max.rows() {
				let Some(&oldest) = self.by_age.first() else {
					return;
				};
				if row.age < oldest {
					continue;
				}
				if chunk.contains(&oldest.row) {
					staged.append(&mut leaving);
					staged.append(&mut coming);
					chunk.clear();
				}
				if let Some(left) = self.drop_row(oldest.row) {
					stage(&mut leaving, ChangeOp::Leave, &left);
				}
			}
			let op = match commit.created.contains(&row.age.row) {
				true => ChangeOp::Insert,
				false => ChangeOp::Enter,
			};
			stage(&mut coming, op, &row);
			chunk.insert(row.age.row);
			self.hold(row);
		}
		staged.append(&mut leaving);
		staged.append(&mut coming);
	}
}

fn follow(held: &mut HashSet<RowNumber>, events: Vec<RowsEvent>) -> StagedCommit {
	let mut staged = StagedCommit::new();
	let mut updates = StagedCommit::new();
	let mut coming = StagedCommit::new();
	for event in events {
		match event {
			RowsEvent::Vanished(row) => {
				if held.remove(&row.age.row) {
					stage(&mut staged, ChangeOp::Remove, &row);
				}
			}
			RowsEvent::Appeared(row) | RowsEvent::Changed(row) => match held.insert(row.age.row) {
				true => stage(&mut coming, ChangeOp::Insert, &row),
				false => stage(&mut updates, ChangeOp::Update, &row),
			},
		}
	}
	staged.append(&mut updates);
	staged.append(&mut coming);
	staged
}

fn stage(commit: &mut StagedCommit, op: ChangeOp, row: &HeldRow) {
	match commit.last_mut() {
		Some(batch)
			if batch.op == op
				&& (Arc::ptr_eq(&batch.layout, &row.layout) || *batch.layout == *row.layout) =>
		{
			batch.rows.push(row.row.clone());
			batch.numbers.get_or_insert_default().push(row.age.row);
		}
		_ => commit.push(StagedBatch {
			op,
			layout: row.layout.clone(),
			rows: vec![row.row.clone()],
			numbers: Some(vec![row.age.row]),
			lease: None,
		}),
	}
}

#[cfg(test)]
mod tests;
