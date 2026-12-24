// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::{
	key::encoded::EncodedKey,
	row::{bytes::EncodedBytes, pod::EncodedPodRow},
};
use reifydb_model::{
	common::CommitVersion,
	delta::{Delta, RemoveAnnounce, SetPre},
	interface::catalog::flow::{FlowId, OperatorId},
	key::{
		any::TaggedKey,
		operator::state::{GroupStateKey, group::GroupId},
	},
};
use reifydb_value::util::cowvec::CowVec;
use reifydb_wal::{error::WalError, lsn::Lsn};

use super::{
	ANNOUNCE_ANNOUNCED, ANNOUNCE_SILENT, ANNOUNCE_UNOBSERVED, HEAD_NONE, HEAD_SOME, OP_REMOVE, OP_SET, PRE_ABSENT,
	PRE_PRESENT, WRITE_REMOVE, WRITE_SET,
};
use crate::interface::operator::{FlowCheckpoint, OperatorSection, OperatorSlice, OperatorStateWrite};

pub(crate) struct Reader<'a> {
	pub(crate) bytes: &'a [u8],
	pub(crate) at: usize,
}

impl<'a> Reader<'a> {
	fn take(&mut self, len: usize) -> Result<&'a [u8], WalError> {
		let end = self.at.checked_add(len).filter(|end| *end <= self.bytes.len()).ok_or_else(|| {
			WalError::Body(format!(
				"truncated at byte {}: needs {len} of {} remaining",
				self.at,
				self.bytes.len() - self.at
			))
		})?;
		let slice = &self.bytes[self.at..end];
		self.at = end;
		Ok(slice)
	}

	fn u8(&mut self) -> Result<u8, WalError> {
		Ok(self.take(1)?[0])
	}

	pub(crate) fn u32(&mut self) -> Result<u32, WalError> {
		let mut buf = [0u8; 4];
		buf.copy_from_slice(self.take(4)?);
		Ok(u32::from_le_bytes(buf))
	}

	pub(crate) fn u64(&mut self) -> Result<u64, WalError> {
		let mut buf = [0u8; 8];
		buf.copy_from_slice(self.take(8)?);
		Ok(u64::from_le_bytes(buf))
	}

	fn group(&mut self) -> Result<GroupId, WalError> {
		let mut buf = [0u8; GroupId::WIDTH];
		buf.copy_from_slice(self.take(GroupId::WIDTH)?);
		Ok(GroupId::from_bytes(buf))
	}

	fn bytes(&mut self) -> Result<&'a [u8], WalError> {
		let len = self.u32()? as usize;
		self.take(len)
	}

	fn encoded(&mut self) -> Result<EncodedBytes, WalError> {
		Ok(EncodedBytes(CowVec::new(self.bytes()?.to_vec())))
	}

	fn key(&mut self) -> Result<TaggedKey, WalError> {
		let at = self.at;
		let key = EncodedKey::new(self.bytes()?);
		TaggedKey::decode(&key).ok_or_else(|| WalError::Body(format!("undecodable key at byte {at}")))
	}

	pub(crate) fn delta(&mut self) -> Result<Delta, WalError> {
		let at = self.at;
		match self.u8()? {
			OP_SET => {
				let key = self.key()?;
				let bytes = self.encoded()?;
				let pre_at = self.at;
				let pre = match self.u8()? {
					PRE_ABSENT => SetPre::Absent,
					PRE_PRESENT => SetPre::Present(self.encoded()?),
					tag => {
						return Err(WalError::Body(format!(
							"unknown pre tag {tag} at byte {pre_at}"
						)));
					}
				};
				Ok(Delta::Set {
					key,
					bytes,
					pre,
				})
			}
			OP_REMOVE => {
				let key = self.key()?;
				let announce_at = self.at;
				let announce = match self.u8()? {
					ANNOUNCE_SILENT => RemoveAnnounce::Silent,
					ANNOUNCE_ANNOUNCED => RemoveAnnounce::Announced {
						pre: self.encoded()?,
					},
					ANNOUNCE_UNOBSERVED => RemoveAnnounce::Unobserved {
						pre: self.encoded()?,
					},
					tag => {
						return Err(WalError::Body(format!(
							"unknown announce tag {tag} at byte {announce_at}"
						)));
					}
				};
				Ok(Delta::Remove {
					key,
					announce,
				})
			}
			op => Err(WalError::Body(format!("unknown delta op {op} at byte {at}"))),
		}
	}

	pub(crate) fn section(&mut self) -> Result<OperatorSection, WalError> {
		let count = self.u32()?;
		let mut slices = Vec::new();
		for _ in 0..count {
			slices.push(self.slice()?);
		}
		Ok(OperatorSection {
			slices,
		})
	}

	fn slice(&mut self) -> Result<OperatorSlice, WalError> {
		let count = self.u32()?;
		let mut writes = Vec::new();
		for _ in 0..count {
			writes.push(self.state_write()?);
		}
		let count = self.u32()?;
		let mut checkpoints = Vec::new();
		for _ in 0..count {
			let flow = FlowId(self.u64()?);
			let version = CommitVersion(self.u64()?);
			checkpoints.push((
				flow,
				FlowCheckpoint {
					version,
					lsn: Lsn::new(self.u64()?),
					head: self.head()?,
				},
			));
		}
		let count = self.u32()?;
		let mut deletes = Vec::new();
		for _ in 0..count {
			deletes.push(FlowId(self.u64()?));
		}
		let count = self.u32()?;
		let mut forgets = Vec::new();
		for _ in 0..count {
			let operator = OperatorId(self.u64()?);
			forgets.push((operator, self.group()?));
		}
		Ok(OperatorSlice {
			writes,
			checkpoints,
			deletes,
			forgets,
		})
	}

	fn head(&mut self) -> Result<Option<FlowId>, WalError> {
		let at = self.at;
		match self.u8()? {
			HEAD_NONE => Ok(None),
			HEAD_SOME => Ok(Some(FlowId(self.u64()?))),
			tag => Err(WalError::Body(format!("unknown checkpoint head tag {tag} at byte {at}"))),
		}
	}

	fn state_write(&mut self) -> Result<(OperatorId, GroupStateKey, OperatorStateWrite), WalError> {
		let operator = OperatorId(self.u64()?);
		let key = GroupStateKey::bound_unchecked(EncodedKey::new(self.bytes()?));
		let at = self.at;
		let write = match self.u8()? {
			WRITE_SET => OperatorStateWrite::Set(EncodedPodRow::from(self.encoded()?)),
			WRITE_REMOVE => OperatorStateWrite::Remove,
			tag => return Err(WalError::Body(format!("unknown operator write tag {tag} at byte {at}"))),
		};
		Ok((operator, key, write))
	}

	pub(crate) fn single_delta(&mut self) -> Result<Delta, WalError> {
		let at = self.at;
		match self.u8()? {
			OP_SET => {
				let key = self.key()?;
				let bytes = self.encoded()?;
				Ok(Delta::Set {
					key,
					bytes,
					pre: SetPre::Unknown,
				})
			}
			OP_REMOVE => Ok(Delta::remove_silent(self.key()?)),
			op => Err(WalError::Body(format!("unknown single delta op {op} at byte {at}"))),
		}
	}
}
