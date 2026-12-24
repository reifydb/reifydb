// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::collections::BTreeMap;

use reifydb_codec::{key::encoded::EncodedKey, row::pod::EncodedPodRow};
use reifydb_model::{
	key::{
		operator::{
			keyspace::due::CellCloseKey,
			state::{GroupStateKey, KeyspaceId, group::GroupId, mask::KeyspaceMask},
		},
		typed::direction::Desc,
	},
	state::{timer::ScannedCell, typed::SuffixBytes},
};

pub const CELL_SCAN_PAIRS: usize = 256;

pub fn cell_keyspaces() -> KeyspaceMask {
	KeyspaceMask::of([KeyspaceId::WINDOW_CELL, KeyspaceId::GUEST_WINDOW_CELL])
}

pub fn scanned_cells(groups: &[GroupId], rows: Vec<(GroupStateKey, EncodedPodRow)>) -> Vec<ScannedCell> {
	let mut found: BTreeMap<GroupId, Vec<(GroupStateKey, EncodedPodRow)>> = BTreeMap::new();
	for (key, row) in rows {
		if let Some(group) = key.group() {
			found.entry(group).or_default().push((key, row));
		}
	}
	groups.iter()
		.map(|group| ScannedCell {
			group: *group,
			rows: found.remove(group).unwrap_or_default(),
		})
		.collect()
}

pub(crate) fn cell_close_key(group: GroupId) -> EncodedKey {
	EncodedKey::new(
		CellCloseKey {
			group: Desc(group),
		}
		.to_suffix_bytes(),
	)
}
