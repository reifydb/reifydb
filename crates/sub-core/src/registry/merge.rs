// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{HashMap, hash_map::Entry},
	mem,
	sync::Arc,
};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_transaction_api::{
	multi::lease::VersionLeaseGuard,
	staged::{StagedBatch, StagedCommit},
};
use reifydb_value::value::{change_op::ChangeOp, row_number::RowNumber};

#[derive(Debug)]
pub struct MergedCommit(Waiting);

#[derive(Debug)]
enum Waiting {
	Single(StagedCommit),
	Net(NetChange),
}

#[derive(Debug)]
struct NetChange {
	lease: Option<VersionLeaseGuard>,
	rows: HashMap<RowNumber, NetRow>,
	arrivals: u64,
}

#[derive(Debug)]
struct NetRow {
	origin: Origin,
	arrived: u64,
	op: ChangeOp,
	layout: Arc<RowLayout>,
	row: Row,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Origin {
	Held,
	Created,
	Entered,
}

impl MergedCommit {
	pub fn new(commit: StagedCommit) -> Self {
		Self(Waiting::Single(commit))
	}

	pub fn merge(&mut self, next: StagedCommit) -> Result<(), StagedCommit> {
		let numbered = |commit: &StagedCommit| commit.iter().all(|batch| batch.numbers.is_some());
		if !numbered(&next) {
			return Err(next);
		}
		match &mut self.0 {
			Waiting::Single(first) if !numbered(first) => return Err(next),
			Waiting::Single(first) => {
				let mut net = NetChange {
					lease: None,
					rows: HashMap::new(),
					arrivals: 0,
				};
				net.add(mem::take(first));
				net.add(next);
				self.0 = Waiting::Net(net);
			}
			Waiting::Net(net) => net.add(next),
		}
		Ok(())
	}

	pub fn is_empty(&self) -> bool {
		match &self.0 {
			Waiting::Single(commit) => commit.is_empty(),
			Waiting::Net(net) => net.rows.is_empty(),
		}
	}

	pub fn rows(&self) -> usize {
		match &self.0 {
			Waiting::Single(commit) => commit.iter().map(|batch| batch.rows.len()).sum(),
			Waiting::Net(net) => net.rows.len(),
		}
	}

	pub fn into_commit(self) -> StagedCommit {
		let net = match self.0 {
			Waiting::Single(commit) => return commit,
			Waiting::Net(net) => net,
		};
		let mut goes = Vec::new();
		let mut updates = Vec::new();
		let mut pushed_out = Vec::new();
		let mut comes = Vec::new();
		let mut rows: Vec<(RowNumber, NetRow)> = net.rows.into_iter().collect();
		rows.sort_unstable_by_key(|(_, row)| row.arrived);
		for (number, row) in rows {
			let gone = matches!(row.op, ChangeOp::Remove | ChangeOp::Leave);
			match (row.origin, gone) {
				(Origin::Held, true) => goes.push((row.op, number, row.layout, row.row)),
				(Origin::Held, false) => updates.push((ChangeOp::Update, number, row.layout, row.row)),
				(_, true) => {
					pushed_out.push((
						ChangeOp::Insert,
						number,
						row.layout.clone(),
						row.row.clone(),
					));
					pushed_out.push((ChangeOp::Leave, number, row.layout, row.row));
				}
				(Origin::Created, false) => comes.push((ChangeOp::Insert, number, row.layout, row.row)),
				(Origin::Entered, false) => comes.push((ChangeOp::Enter, number, row.layout, row.row)),
			}
		}
		let mut commit = StagedCommit::new();
		for (op, number, layout, row) in goes.into_iter().chain(updates).chain(pushed_out).chain(comes) {
			match commit.last_mut() {
				Some(StagedBatch {
					op: last_op,
					layout: last_layout,
					rows,
					numbers: Some(numbers),
					..
				}) if *last_op == op
					&& (Arc::ptr_eq(last_layout, &layout) || **last_layout == *layout) =>
				{
					rows.push(row);
					numbers.push(number);
				}
				_ => commit.push(StagedBatch {
					op,
					layout,
					rows: vec![row],
					numbers: Some(vec![number]),
					lease: net.lease.clone(),
				}),
			}
		}
		commit
	}
}

impl NetChange {
	fn add(&mut self, commit: StagedCommit) {
		for batch in commit {
			if batch.lease.is_some() {
				self.lease = batch.lease;
			}
			for (number, row) in batch.numbers.into_iter().flatten().zip(batch.rows) {
				match self.rows.entry(number) {
					Entry::Occupied(mut entry) => {
						let cancelled = match entry.get().origin {
							Origin::Held => false,
							Origin::Created => batch.op == ChangeOp::Remove,
							Origin::Entered => {
								matches!(batch.op, ChangeOp::Remove | ChangeOp::Leave)
							}
						};
						if cancelled {
							entry.remove();
							continue;
						}
						let net = entry.get_mut();
						net.op = batch.op;
						net.layout = batch.layout.clone();
						net.row = row;
					}
					Entry::Vacant(entry) => {
						entry.insert(NetRow {
							origin: match batch.op {
								ChangeOp::Insert => Origin::Created,
								ChangeOp::Enter => Origin::Entered,
								ChangeOp::Update
								| ChangeOp::Remove
								| ChangeOp::Leave => Origin::Held,
							},
							arrived: self.arrivals,
							op: batch.op,
							layout: batch.layout.clone(),
							row,
						});
						self.arrivals += 1;
					}
				}
			}
		}
	}
}
