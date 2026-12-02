// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::HashSet, path::Path};

use reifydb_codec::log::{LogIndex, LogOffset, LogVersion, Term, index::TimestampRange, record::Record};
use reifydb_runtime::io::fs::{Create, Filesystem, FsError, Open, ReadDir, Rename, SyncDir, Unlink};
use reifydb_value::value::datetime::DateTime;

use crate::{
	error::StoreLogError,
	index::{Index, header},
	partition::{Config, base_of, index_base_of, index_name, log_name, name_of},
	segment::{STAGING_SUFFIX, Scan, Segment, scan},
};

pub(crate) fn base_indexes_of<F: Filesystem + Open>(
	fs: &F,
	dir: &Path,
	bases: &[LogVersion],
	active: LogIndex,
) -> Result<Vec<LogIndex>, StoreLogError> {
	let mut out = vec![active; bases.len()];
	for at in (0..bases.len() - 1).rev() {
		out[at] = match header(fs, &dir.join(index_name(bases[at]))) {
			Ok(found) => found.base_index,
			Err(error) if !rebuildable(&error) => return Err(error),
			Err(_) => rescanned_base_index(fs, dir, bases[at], out[at + 1])?,
		};
	}
	if !out.windows(2).all(|pair| pair[0] < pair[1]) {
		for at in (0..bases.len() - 1).rev() {
			out[at] = rescanned_base_index(fs, dir, bases[at], out[at + 1])?;
		}
	}
	Ok(out)
}

fn rescanned_base_index<F: Filesystem + Open>(
	fs: &F,
	dir: &Path,
	base: LogVersion,
	fallback: LogIndex,
) -> Result<LogIndex, StoreLogError> {
	Ok(match scan(fs, &dir.join(log_name(base)))?.records.first() {
		Some(record) => record.index,
		None => fallback,
	})
}

pub(crate) fn sweep<F: ReadDir + Unlink>(fs: &F, dir: &Path) -> Result<(), StoreLogError> {
	let entries = fs.read_dir(dir)?;
	let bases: HashSet<LogVersion> = entries.iter().filter_map(|path| name_of(path)).filter_map(base_of).collect();
	for path in &entries {
		if path.as_os_str().as_encoded_bytes().ends_with(STAGING_SUFFIX.as_bytes()) {
			remove(fs, path)?;
			continue;
		}
		if let Some(base) = name_of(path).and_then(index_base_of)
			&& !bases.contains(&base)
		{
			remove(fs, path)?;
		}
	}
	Ok(())
}

pub(crate) fn expired<F: Filesystem + Open>(
	fs: &F,
	dir: &Path,
	base: LogVersion,
	deadline: DateTime,
) -> Result<bool, StoreLogError> {
	match header(fs, &dir.join(index_name(base))) {
		Ok(found) => Ok(found.timestamps.is_some_and(|range| range.max <= deadline)),
		Err(error) if rebuildable(&error) => Ok(false),
		Err(error) => Err(error),
	}
}

pub(crate) fn rebuildable(error: &StoreLogError) -> bool {
	matches!(
		error,
		StoreLogError::NotFound(_)
			| StoreLogError::IndexShort { .. }
			| StoreLogError::IndexMagic { .. }
			| StoreLogError::IndexCorrupt(_)
	)
}

pub(crate) fn remove<F: Unlink>(fs: &F, path: &Path) -> Result<(), StoreLogError> {
	match fs.unlink(path) {
		Err(FsError::NotFound(_)) => Ok(()),
		other => Ok(other?),
	}
}

pub(crate) fn discard<F: Unlink>(fs: &F, dir: &Path, base: LogVersion) -> Result<(), StoreLogError> {
	remove(fs, &dir.join(index_name(base)))?;
	remove(fs, &dir.join(log_name(base)))
}

pub(crate) fn rebuild<F: Filesystem + Create + Open + Rename + SyncDir + Unlink>(
	fs: &F,
	dir: &Path,
	config: Config,
	base: LogVersion,
	scan: &Scan,
) -> Result<Index<F>, StoreLogError> {
	let first = scan.records.first().expect("a rebuild without records is discarded, never rebuilt");
	let path = dir.join(index_name(base));
	remove(fs, &path)?;
	let mut index = Index::create(fs, &path, base, first.index, config.index_interval)?;
	let mut at = LogOffset::ZERO;
	for record in &scan.records {
		index.append(record.version, record.index, at)?;
		at = at.advance(record.encoded_len() as u64);
	}
	index.sync()?;
	Ok(index)
}

pub(crate) fn new_pair<F: Filesystem + Create + Open + Rename + SyncDir + Unlink>(
	fs: &F,
	dir: &Path,
	config: Config,
	base: LogVersion,
	base_index: LogIndex,
) -> Result<(Segment<F>, Index<F>), StoreLogError> {
	let segment = Segment::create(fs, &dir.join(log_name(base)), config.segment_bytes)?;
	let index = Index::create(fs, &dir.join(index_name(base)), base, base_index, config.index_interval)?;
	Ok((segment, index))
}

pub(crate) fn last_of<F: Filesystem + Open>(
	fs: &F,
	dir: &Path,
	bases: &[LogVersion],
	active: Option<&Record>,
) -> Result<Option<(LogVersion, LogIndex, Term)>, StoreLogError> {
	if let Some(record) = active {
		return Ok(Some((record.version, record.index, record.term)));
	}
	for base in bases.iter().rev().skip(1) {
		let scanned = scan(fs, &dir.join(log_name(*base)))?;
		if let Some(record) = scanned.records.last() {
			return Ok(Some((record.version, record.index, record.term)));
		}
	}
	Ok(None)
}

pub(crate) fn after(index: LogIndex) -> LogIndex {
	LogIndex::new(index.as_u64() + 1)
}

pub(crate) fn before(index: LogIndex) -> LogIndex {
	LogIndex::new(index.as_u64().saturating_sub(1))
}

pub(crate) fn widen(range: Option<TimestampRange>, timestamp: DateTime) -> Option<TimestampRange> {
	Some(match range {
		None => TimestampRange {
			min: timestamp,
			max: timestamp,
		},
		Some(range) => TimestampRange {
			min: range.min.min(timestamp),
			max: range.max.max(timestamp),
		},
	})
}
