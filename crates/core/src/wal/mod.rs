// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod lsn;
mod reader;
pub mod sync;

use std::{
	error::Error,
	fmt::{self, Display, Formatter},
};

use reifydb_model::{
	common::{CommitVersion, SourceVersion},
	delta::{Delta, RemoveAnnounce, SetPre},
	interface::catalog::flow::FlowId,
};

use crate::{
	interface::operator::{OperatorSection, OperatorStateWrite},
	wal::reader::Reader,
};

const OP_SET: u8 = 0;
const OP_REMOVE: u8 = 1;

const PRE_ABSENT: u8 = 0;
const PRE_PRESENT: u8 = 1;

const ANNOUNCE_SILENT: u8 = 0;
const ANNOUNCE_ANNOUNCED: u8 = 1;
const ANNOUNCE_UNOBSERVED: u8 = 2;

const WRITE_SET: u8 = 0;
const WRITE_REMOVE: u8 = 1;

const HEAD_NONE: u8 = 0;
const HEAD_SOME: u8 = 1;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordError {
	pub reason: String,
}

impl RecordError {
	pub fn new(reason: String) -> Self {
		Self {
			reason,
		}
	}
}

impl Display for RecordError {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		write!(f, "{}", self.reason)
	}
}

impl Error for RecordError {}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitRecord {
	pub version: CommitVersion,
	pub source: SourceVersion,
	pub deltas: Vec<Delta>,
	pub operator: OperatorSection,
	pub layers: Vec<CommitLayer>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommitLayer {
	pub source: SourceVersion,
	pub deltas: Vec<Delta>,
}

impl CommitRecord {
	pub const KIND: u32 = 1;

	pub fn stamp(encoded: &mut [u8], version: CommitVersion, source: SourceVersion) {
		encoded[..8].copy_from_slice(&version.0.to_le_bytes());
		encoded[8..16].copy_from_slice(&source.0.to_le_bytes());
	}

	pub fn encode_head(deltas: &[&Delta], merged: usize, out: &mut Vec<u8>) {
		out.extend_from_slice(&CommitVersion(0).0.to_le_bytes());
		out.extend_from_slice(&SourceVersion(0).0.to_le_bytes());
		put_len(out, deltas.len() + merged);
		for delta in deltas {
			put_delta(out, CommitVersion(0), delta);
		}
	}

	pub fn encode_tail(merged: &[&Delta], out: &mut Vec<u8>) {
		for delta in merged {
			put_delta(out, CommitVersion(0), delta);
		}
		put_len(out, OperatorSection::default().slices.len());
	}

	pub fn encode_refs(
		version: CommitVersion,
		source: SourceVersion,
		deltas: &[&Delta],
		section: &OperatorSection,
		layers: &[CommitLayer],
		out: &mut Vec<u8>,
	) {
		out.extend_from_slice(&version.0.to_le_bytes());
		out.extend_from_slice(&source.0.to_le_bytes());
		put_len(out, deltas.len());
		for delta in deltas {
			put_delta(out, version, delta);
		}
		put_len(out, section.slices.len());
		for slice in &section.slices {
			put_len(out, slice.writes.len());
			for (operator, key, write) in &slice.writes {
				out.extend_from_slice(&operator.0.to_le_bytes());
				put_bytes(out, key.as_slice());
				match write {
					OperatorStateWrite::Set(row) => {
						out.push(WRITE_SET);
						put_bytes(out, row.as_slice());
					}
					OperatorStateWrite::Remove => out.push(WRITE_REMOVE),
				}
			}
			put_len(out, slice.checkpoints.len());
			for (flow, checkpoint) in &slice.checkpoints {
				out.extend_from_slice(&flow.0.to_le_bytes());
				out.extend_from_slice(&checkpoint.version.0.to_le_bytes());
				out.extend_from_slice(&checkpoint.lsn.as_u64().to_le_bytes());
				put_head(out, checkpoint.head);
			}
			put_len(out, slice.deletes.len());
			for flow in &slice.deletes {
				out.extend_from_slice(&flow.0.to_le_bytes());
			}
			put_len(out, slice.forgets.len());
			for (operator, group) in &slice.forgets {
				out.extend_from_slice(&operator.0.to_le_bytes());
				out.extend_from_slice(group.as_bytes());
			}
		}
		if layers.len() < 2 {
			return;
		}
		put_len(out, layers.len());
		for layer in layers {
			out.extend_from_slice(&layer.source.0.to_le_bytes());
			put_len(out, layer.deltas.len());
			for delta in &layer.deltas {
				put_delta(out, version, delta);
			}
		}
	}
}

impl CommitRecord {
	pub fn record_kind(&self) -> u32 {
		Self::KIND
	}

	pub fn encode_record(&self, out: &mut Vec<u8>) {
		Self::encode_refs(
			self.version,
			self.source,
			&self.deltas.iter().collect::<Vec<_>>(),
			&self.operator,
			&self.layers,
			out,
		);
	}

	pub fn decode_record(kind: u32, bytes: &[u8]) -> Result<Self, RecordError> {
		if kind != Self::KIND {
			return Err(RecordError::new(format!("unknown commit record kind {kind}")));
		}
		let mut reader = Reader {
			bytes,
			at: 0,
		};
		let version = CommitVersion(reader.u64()?);
		let source = SourceVersion(reader.u64()?);
		let count = reader.u32()?;
		let mut deltas = Vec::new();
		for _ in 0..count {
			deltas.push(reader.delta()?);
		}
		let operator = reader.section()?;
		let layer_count = match bytes.get(reader.at..reader.at + 4) {
			Some(count) if u32::from_le_bytes([count[0], count[1], count[2], count[3]]) >= 2 => {
				reader.u32()?
			}
			_ => 0,
		};
		let mut layers = Vec::new();
		for _ in 0..layer_count {
			let source = SourceVersion(reader.u64()?);
			let count = reader.u32()?;
			let mut deltas = Vec::new();
			for _ in 0..count {
				deltas.push(reader.delta()?);
			}
			layers.push(CommitLayer {
				source,
				deltas,
			});
		}
		if reader.at != bytes.len() {
			return Err(RecordError::new(format!(
				"{} trailing bytes after delta {count}",
				bytes.len() - reader.at
			)));
		}
		Ok(Self {
			version,
			source,
			deltas,
			operator,
			layers,
		})
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SingleRecord {
	pub deltas: Vec<Delta>,
}

impl SingleRecord {
	pub const KIND: u32 = 2;

	pub fn encode_deltas(deltas: &[Delta], out: &mut Vec<u8>) {
		put_len(out, deltas.len());
		for delta in deltas {
			match delta {
				Delta::Set {
					key,
					bytes,
					..
				} => {
					out.push(OP_SET);
					put_bytes(out, key.encode().as_bytes());
					put_bytes(out, bytes.as_ref());
				}
				Delta::Remove {
					key,
					..
				} => {
					out.push(OP_REMOVE);
					put_bytes(out, key.encode().as_bytes());
				}
			}
		}
	}
}

impl SingleRecord {
	pub fn record_kind(&self) -> u32 {
		Self::KIND
	}

	pub fn encode_record(&self, out: &mut Vec<u8>) {
		Self::encode_deltas(&self.deltas, out);
	}

	pub fn decode_record(kind: u32, bytes: &[u8]) -> Result<Self, RecordError> {
		if kind != Self::KIND {
			return Err(RecordError::new(format!("unknown single record kind {kind}")));
		}
		let mut reader = Reader {
			bytes,
			at: 0,
		};
		let count = reader.u32()?;
		let mut deltas = Vec::new();
		for _ in 0..count {
			deltas.push(reader.single_delta()?);
		}
		if reader.at != bytes.len() {
			return Err(RecordError::new(format!(
				"{} trailing bytes after single delta {count}",
				bytes.len() - reader.at
			)));
		}
		Ok(Self {
			deltas,
		})
	}
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum WalRecord {
	Multi(CommitRecord),
	Single(SingleRecord),
}

impl WalRecord {
	pub fn record_kind(&self) -> u32 {
		match self {
			WalRecord::Multi(record) => record.record_kind(),
			WalRecord::Single(record) => record.record_kind(),
		}
	}

	pub fn encode_record(&self, out: &mut Vec<u8>) {
		match self {
			WalRecord::Multi(record) => record.encode_record(out),
			WalRecord::Single(record) => record.encode_record(out),
		}
	}

	pub fn decode_record(kind: u32, bytes: &[u8]) -> Result<Self, RecordError> {
		match kind {
			CommitRecord::KIND => Ok(WalRecord::Multi(CommitRecord::decode_record(kind, bytes)?)),
			SingleRecord::KIND => Ok(WalRecord::Single(SingleRecord::decode_record(kind, bytes)?)),
			kind => Err(RecordError::new(format!("unknown wal record kind {kind}"))),
		}
	}
}

fn put_delta(out: &mut Vec<u8>, version: CommitVersion, delta: &Delta) {
	match delta {
		Delta::Set {
			key,
			bytes,
			pre,
		} => {
			out.push(OP_SET);
			put_bytes(out, key.encode().as_bytes());
			put_bytes(out, bytes.as_ref());
			match pre {
				SetPre::Absent => out.push(PRE_ABSENT),
				SetPre::Present(pre) => {
					out.push(PRE_PRESENT);
					put_bytes(out, pre.as_ref());
				}
				SetPre::Unknown => {
					panic!("commit {} has an unresolved pre for key {:?}", version.0, key)
				}
			}
		}
		Delta::Remove {
			key,
			announce,
		} => {
			out.push(OP_REMOVE);
			put_bytes(out, key.encode().as_bytes());
			match announce {
				RemoveAnnounce::Silent => out.push(ANNOUNCE_SILENT),
				RemoveAnnounce::Announced {
					pre,
				} => {
					out.push(ANNOUNCE_ANNOUNCED);
					put_bytes(out, pre.as_ref());
				}
				RemoveAnnounce::Unobserved {
					pre,
				} => {
					out.push(ANNOUNCE_UNOBSERVED);
					put_bytes(out, pre.as_ref());
				}
			}
		}
	}
}

fn put_head(out: &mut Vec<u8>, head: Option<FlowId>) {
	match head {
		Some(head) => {
			out.push(HEAD_SOME);
			out.extend_from_slice(&head.0.to_le_bytes());
		}
		None => out.push(HEAD_NONE),
	}
}

fn put_len(out: &mut Vec<u8>, len: usize) {
	let len = u32::try_from(len).unwrap_or_else(|_| panic!("commit record length {len} does not fit in u32"));
	out.extend_from_slice(&len.to_le_bytes());
}

fn put_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
	put_len(out, bytes.len());
	out.extend_from_slice(bytes);
}
