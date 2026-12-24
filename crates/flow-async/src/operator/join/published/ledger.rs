// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::row::bytes::EncodedBytes;
use reifydb_flow_window::state_access::mint_row_numbers;
use reifydb_model::{internal_err, key::operator::state::group::GroupId, state::join::ContentVersion};
use reifydb_value::{error::ValueError, util::cowvec::CowVec, value::row_number::RowNumber};

use crate::operator::{
	host::HostContext,
	join::published::{
		Pin, Published, PublishedEntry, PublishedLedger, PublishedRight, TAG_JOINED, TAG_UNMATCHED, cached,
		decode_pin, right_of, sort_entries,
	},
};

impl PublishedLedger {
	pub(crate) fn publish(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
		right: RowNumber,
		content: &EncodedBytes,
	) -> Result<(RowNumber, bool), ValueError> {
		self.publish_as(host, group, left, right, content, None)
	}

	pub(crate) fn publish_as(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
		right: RowNumber,
		content: &EncodedBytes,
		reuse: Option<RowNumber>,
	) -> Result<(RowNumber, bool), ValueError> {
		let version = ContentVersion::of(content);
		let mut set = self.published_set(host, group, left)?;
		let published =
			match set.entries.iter().position(|entry| entry.tag == TAG_JOINED && entry.right == right.0) {
				Some(index) => {
					let previous = ContentVersion(set.entries[index].version);
					let row_number = RowNumber(set.entries[index].row_number);
					if previous == version {
						return Ok((row_number, false));
					}
					self.unpin(host, group, right, previous)?;
					set.entries[index].version = version.0;
					(row_number, false)
				}
				None => {
					let row_number = match reuse {
						Some(id) => id,
						None => mint_row_numbers(host, 1)?,
					};
					set.entries.push(PublishedEntry {
						tag: TAG_JOINED,
						right: right.0,
						version: version.0,
						row_number: row_number.0,
					});
					(row_number, true)
				}
			};
		sort_entries(&mut set);
		self.write_published_set(group, left, &set)?;
		self.pin(host, group, right, version)?;
		Ok(published)
	}

	pub(crate) fn published(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
	) -> Result<Vec<Published>, ValueError> {
		Ok(self.published_set(host, group, left)?
			.entries
			.iter()
			.filter_map(|entry| {
				right_of(entry).map(|right| Published {
					right,
					version: ContentVersion(entry.version),
					row_number: RowNumber(entry.row_number),
				})
			})
			.collect())
	}

	pub(crate) fn publish_unmatched(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
	) -> Result<(RowNumber, bool), ValueError> {
		self.publish_unmatched_as(host, group, left, None)
	}

	pub(crate) fn publish_unmatched_as(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
		reuse: Option<RowNumber>,
	) -> Result<(RowNumber, bool), ValueError> {
		let mut set = self.published_set(host, group, left)?;
		if let Some(entry) = set.entries.iter().find(|entry| entry.tag == TAG_UNMATCHED) {
			return Ok((RowNumber(entry.row_number), false));
		}
		let row_number = match reuse {
			Some(id) => id,
			None => mint_row_numbers(host, 1)?,
		};
		set.entries.push(PublishedEntry {
			tag: TAG_UNMATCHED,
			right: 0,
			version: 0,
			row_number: row_number.0,
		});
		sort_entries(&mut set);
		self.write_published_set(group, left, &set)?;
		Ok((row_number, true))
	}

	pub(crate) fn release_unmatched(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
	) -> Result<(), ValueError> {
		let mut set = self.published_set(host, group, left)?;
		set.entries.retain(|entry| entry.tag != TAG_UNMATCHED);
		self.write_published_set(group, left, &set)
	}

	pub(crate) fn release_all(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
	) -> Result<(), ValueError> {
		let mut set = self.published_set(host, group, left)?;
		let held = set.entries.len();
		let mut joined: Vec<(RowNumber, ContentVersion)> = Vec::new();
		set.entries.retain(|entry| match right_of(entry) {
			Some(PublishedRight::Row(right)) => {
				joined.push((right, ContentVersion(entry.version)));
				false
			}
			Some(PublishedRight::Unmatched) => false,
			None => true,
		});
		if set.entries.len() == held {
			return Ok(());
		}
		self.write_published_set(group, left, &set)?;
		for (right, version) in joined {
			self.unpin(host, group, right, version)?;
		}
		Ok(())
	}

	pub(crate) fn release(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		left: RowNumber,
		right: RowNumber,
	) -> Result<Option<EncodedBytes>, ValueError> {
		let mut set = self.published_set(host, group, left)?;
		let Some(index) =
			set.entries.iter().position(|entry| entry.tag == TAG_JOINED && entry.right == right.0)
		else {
			return Ok(None);
		};
		let version = ContentVersion(set.entries.remove(index).version);
		self.write_published_set(group, left, &set)?;
		self.unpin(host, group, right, version)
	}

	pub(crate) fn stash(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		right: RowNumber,
		content: &EncodedBytes,
	) -> Result<(), ValueError> {
		let version = ContentVersion::of(content);
		let key = self.pin_key(group, right, version);
		let Some(mut pin) = cached(host, &self.pins, &key, decode_pin)? else {
			return Ok(());
		};
		if pin.stashed.is_some() {
			return Ok(());
		}
		pin.stashed = Some(content.0.to_vec());
		self.hold(&self.pins, key, Some(pin));
		Ok(())
	}

	fn pin(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		right: RowNumber,
		version: ContentVersion,
	) -> Result<(), ValueError> {
		let key = self.pin_key(group, right, version);
		let mut pin = cached(host, &self.pins, &key, decode_pin)?.unwrap_or(Pin {
			refs: 0,
			stashed: None,
		});
		pin.refs += 1;
		self.hold(&self.pins, key, Some(pin));
		Ok(())
	}

	fn unpin(
		&self,
		host: &mut dyn HostContext,
		group: GroupId,
		right: RowNumber,
		version: ContentVersion,
	) -> Result<Option<EncodedBytes>, ValueError> {
		let key = self.pin_key(group, right, version);
		let Some(mut pin) = cached(host, &self.pins, &key, decode_pin)?.filter(|pin| pin.refs > 0) else {
			return internal_err!(
				"an unpin of right row {} found no live reference; every published pair holds one, so the \
				 count has drifted and the stashed bytes a later withdraw needs are gone",
				right.0
			);
		};
		pin.refs -= 1;
		let content = pin.stashed.clone().map(|bytes| EncodedBytes(CowVec::new(bytes)));
		match pin.refs {
			0 => self.hold(&self.pins, key, None),
			_ => self.hold(&self.pins, key, Some(pin)),
		}
		Ok(content)
	}
}
