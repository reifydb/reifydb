// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::path::{Path, PathBuf};

use reifydb_codec::log::{LogOffset, LogVersion, record::Record};
use reifydb_runtime::io::fs::{Filesystem, Len, Open, ReadDir};

use crate::{
	error::StoreLogError,
	index::{offset_of, read},
	partition::{bases_in, files::rebuildable, index_name, log_name},
	segment::{Stop, Torn, scan_upto},
};

const SEEK_BATCH: usize = 64;

pub struct Cursor<'a, F: Filesystem> {
	fs: &'a F,
	dir: PathBuf,
	bases: Vec<LogVersion>,
	at: usize,
	offset: LogOffset,
	last: Option<LogVersion>,
	torn: Option<Torn>,
	end: Option<(LogVersion, LogOffset)>,
}

impl<'a, F: Filesystem + Open + ReadDir> Cursor<'a, F> {
	pub fn open(
		fs: &'a F,
		dir: &Path,
		after: Option<LogVersion>,
		torn: Option<Torn>,
	) -> Result<Self, StoreLogError> {
		Self::open_bounded(fs, dir, after, torn, None)
	}

	pub fn open_bounded(
		fs: &'a F,
		dir: &Path,
		after: Option<LogVersion>,
		torn: Option<Torn>,
		end: Option<(LogVersion, LogOffset)>,
	) -> Result<Self, StoreLogError> {
		let mut bases = bases_in(fs, dir)?;
		if let Some((base, _)) = end {
			bases.retain(|found| *found <= base);
		}
		let Some(oldest) = bases.first().copied() else {
			return Err(StoreLogError::NotFound(dir.to_path_buf()));
		};
		if let Some(after) = after
			&& after.as_u64() + 1 < oldest.as_u64()
		{
			return Err(StoreLogError::Purged {
				dir: dir.to_path_buf(),
				requested: after,
				oldest,
			});
		}
		let after = after.unwrap_or(LogVersion::ZERO);
		let at = bases.partition_point(|base| *base <= after).saturating_sub(1);
		let path = dir.join(log_name(bases[at]));
		let entries = match read(fs, &dir.join(index_name(bases[at]))) {
			Ok((_, entries)) => entries,
			Err(error) if rebuildable(&error) => Vec::new(),
			Err(error) => return Err(error),
		};
		let from = torn.filter(|torn| torn.base == bases[at]).map(|torn| torn.from);
		let bound = end.filter(|(base, _)| *base == bases[at]).map(|(_, offset)| offset);
		let (offset, last) = seek(fs, &path, offset_of(&entries, after), after, from, bound)?;
		Ok(Self {
			fs,
			dir: dir.to_path_buf(),
			bases,
			at,
			offset,
			last,
			torn,
			end,
		})
	}

	pub fn next_batch(&mut self, max: usize) -> Result<Vec<Record>, StoreLogError> {
		let mut out = Vec::new();
		while out.len() < max {
			let path = self.dir.join(log_name(self.bases[self.at]));
			let from = self.torn.filter(|torn| torn.base == self.bases[self.at]).map(|torn| torn.from);
			let end = self.end.filter(|(base, _)| *base == self.bases[self.at]).map(|(_, offset)| offset);
			let scan = match scan_upto(self.fs, &path, self.offset, self.last, max - out.len(), from, end) {
				Ok(scan) => scan,
				Err(StoreLogError::NotFound(missing)) => return Err(self.reclaimed_or(missing)?),
				Err(error) => return Err(error),
			};
			for record in &scan.records {
				self.offset = self.offset.advance(record.encoded_len() as u64);
				self.last = Some(record.version);
			}
			out.extend(scan.records);
			match scan.stop {
				Stop::Limit => continue,
				Stop::Unwritten | Stop::Eof => {
					if end.is_some() || !self.followed()? {
						break;
					}
					let len = self.fs.open(&path)?.len()?;
					if self.offset.as_u64() != len {
						return Err(StoreLogError::SegmentIncomplete {
							end: self.offset,
							len,
							path,
						});
					}
					self.at += 1;
					self.offset = LogOffset::ZERO;
				}
				Stop::Stale(_) if self.offset == LogOffset::ZERO && self.last.is_some() => {
					return Err(StoreLogError::SegmentOutOfOrder {
						previous: self.last.expect("guarded above"),
						found: first_version(self.fs, &path)?,
						path,
					});
				}
				Stop::Corrupt(_) | Stop::Stale(_) => {
					if self.followed()? {
						return Err(StoreLogError::SegmentIncomplete {
							end: scan.end,
							len: self.fs.open(&path)?.len()?,
							path,
						});
					}
					break;
				}
			}
		}
		Ok(out)
	}

	pub fn version(&self) -> Option<LogVersion> {
		self.last
	}

	pub fn base(&self) -> LogVersion {
		self.bases[self.at]
	}

	pub fn offset(&self) -> LogOffset {
		self.offset
	}

	fn reclaimed_or(&self, missing: PathBuf) -> Result<StoreLogError, StoreLogError> {
		let bases = bases_in(self.fs, &self.dir)?;
		let base = self.bases[self.at];
		if bases.contains(&base) {
			return Ok(StoreLogError::NotFound(missing));
		}
		Ok(StoreLogError::Purged {
			dir: self.dir.clone(),
			requested: self.last.unwrap_or(base),
			oldest: bases.first().copied().unwrap_or(base),
		})
	}

	fn followed(&mut self) -> Result<bool, StoreLogError> {
		if self.at + 1 < self.bases.len() {
			return Ok(true);
		}
		let bases = bases_in(self.fs, &self.dir)?;
		let base = self.bases[self.at];
		let Some(at) = bases.iter().position(|found| *found == base) else {
			return Err(StoreLogError::Purged {
				dir: self.dir.clone(),
				requested: self.last.unwrap_or(base),
				oldest: bases.first().copied().unwrap_or(base),
			});
		};
		self.bases = bases;
		self.at = at;
		Ok(self.at + 1 < self.bases.len())
	}
}

fn first_version<F: Filesystem + Open>(fs: &F, path: &Path) -> Result<LogVersion, StoreLogError> {
	match scan_upto(fs, path, LogOffset::ZERO, None, 1, None, None)?.records.first() {
		Some(record) => Ok(record.version),
		None => Err(StoreLogError::SegmentIncomplete {
			end: LogOffset::ZERO,
			len: fs.open(path)?.len()?,
			path: path.to_path_buf(),
		}),
	}
}

fn seek<F: Filesystem + Open>(
	fs: &F,
	path: &Path,
	from: LogOffset,
	after: LogVersion,
	torn: Option<LogOffset>,
	end: Option<LogOffset>,
) -> Result<(LogOffset, Option<LogVersion>), StoreLogError> {
	let mut at = from;
	let mut last = None;
	loop {
		let scan = scan_upto(fs, path, at, last, SEEK_BATCH, torn, end)?;
		for record in &scan.records {
			if record.version > after {
				return Ok((at, last));
			}
			at = at.advance(record.encoded_len() as u64);
			last = Some(record.version);
		}
		if scan.stop != Stop::Limit {
			return Ok((at, last));
		}
	}
}

#[cfg(test)]
pub(crate) mod tests;
