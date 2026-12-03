// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod id_length;

use std::path::{Path, PathBuf};

use id_length::IdLength;
use reifydb_codec::log::{
	LogVersion,
	reader::{HINT_BYTES, Hint},
};
use reifydb_runtime::io::fs::{
	Create, Filesystem, FsError, Len, Mkdir, Open, ReadDir, Rename, SyncData, SyncDir, Unlink,
};

use crate::{
	error::StoreLogError,
	segment::{STAGING_SUFFIX, discard, parent, read_exact, staging, write_all},
};

pub const DIR_NAME: &str = "readers";

pub fn register<F: Filesystem + Create + Mkdir + Open + Rename + SyncDir + Unlink>(
	fs: &F,
	dir: &Path,
	id: &str,
) -> Result<(), StoreLogError> {
	let path = path_of(dir, id)?;
	make_dir(fs, &dir.join(DIR_NAME))?;
	match fs.open(&path) {
		Ok(_) => return Err(StoreLogError::AlreadyExists(path)),
		Err(FsError::NotFound(_)) => {}
		Err(error) => return Err(error.into()),
	}
	publish(fs, &path, LogVersion::ZERO)
}

pub fn unregister<F: Filesystem + Unlink>(fs: &F, dir: &Path, id: &str) -> Result<(), StoreLogError> {
	discard(fs, &path_of(dir, id)?)
}

pub fn record<F: Filesystem + Create + Open + Rename + SyncDir + Unlink>(
	fs: &F,
	dir: &Path,
	id: &str,
	version: LogVersion,
) -> Result<(), StoreLogError> {
	let path = path_of(dir, id)?;
	match fs.open(&path) {
		Ok(_) => {}
		Err(FsError::NotFound(_)) => return Err(StoreLogError::NotFound(path)),
		Err(error) => return Err(error.into()),
	}
	publish(fs, &path, version)
}

pub fn version_of<F: Filesystem + Open>(fs: &F, dir: &Path, id: &str) -> Result<LogVersion, StoreLogError> {
	hint_or_start(fs, &path_of(dir, id)?)
}

pub fn log_floor<F: Filesystem + Open + ReadDir>(fs: &F, dir: &Path) -> Result<Option<LogVersion>, StoreLogError> {
	let entries = match fs.read_dir(&dir.join(DIR_NAME)) {
		Ok(entries) => entries,
		Err(FsError::NotFound(_)) => return Ok(None),
		Err(error) => return Err(error.into()),
	};
	let mut lowest: Option<LogVersion> = None;
	for path in entries {
		if path.as_os_str().as_encoded_bytes().ends_with(STAGING_SUFFIX.as_bytes()) {
			continue;
		}
		let pinned = hint_or_start(fs, &path)?;
		lowest = Some(lowest.map_or(pinned, |low| low.min(pinned)));
	}
	Ok(lowest)
}

pub fn readers<F: Filesystem + Open + ReadDir>(fs: &F, dir: &Path) -> Result<Vec<(String, LogVersion)>, StoreLogError> {
	let entries = match fs.read_dir(&dir.join(DIR_NAME)) {
		Ok(entries) => entries,
		Err(FsError::NotFound(_)) => return Ok(Vec::new()),
		Err(error) => return Err(error.into()),
	};
	let mut out = Vec::new();
	for path in entries {
		if path.as_os_str().as_encoded_bytes().ends_with(STAGING_SUFFIX.as_bytes()) {
			continue;
		}
		let Some(id) = path.file_name().and_then(|name| name.to_str()) else {
			continue;
		};
		let hint = hint_or_start(fs, &path)?;
		out.push((id.to_string(), hint));
	}
	out.sort_by(|a, b| a.0.cmp(&b.0));
	Ok(out)
}

pub fn clamp<F: Filesystem + Create + Open + ReadDir + Rename + SyncDir + Unlink>(
	fs: &F,
	dir: &Path,
	ceiling: LogVersion,
) -> Result<(), StoreLogError> {
	let entries = match fs.read_dir(&dir.join(DIR_NAME)) {
		Ok(entries) => entries,
		Err(FsError::NotFound(_)) => return Ok(()),
		Err(error) => return Err(error.into()),
	};
	for path in entries {
		if path.as_os_str().as_encoded_bytes().ends_with(STAGING_SUFFIX.as_bytes()) {
			continue;
		}
		if read(fs, &path)?.is_some_and(|pinned| pinned > ceiling) {
			publish(fs, &path, ceiling)?;
		}
	}
	Ok(())
}

pub fn path_of(dir: &Path, id: &str) -> Result<PathBuf, StoreLogError> {
	if !valid(id) {
		return Err(StoreLogError::InvalidReaderId {
			dir: dir.to_path_buf(),
			id: id.to_string(),
		});
	}
	Ok(dir.join(DIR_NAME).join(id))
}

fn valid(id: &str) -> bool {
	if id.is_empty() || id.len() > IdLength::MAX.bytes() || id == "." || id == ".." {
		return false;
	}
	if id.ends_with(STAGING_SUFFIX) {
		return false;
	}
	id.chars().all(|at| at.is_ascii_alphanumeric() || at == '-' || at == '_' || at == '.')
}

fn hint_or_start<F: Filesystem + Open>(fs: &F, path: &Path) -> Result<LogVersion, StoreLogError> {
	Ok(read(fs, path)?.unwrap_or(LogVersion::ZERO))
}

fn read<F: Filesystem + Open>(fs: &F, path: &Path) -> Result<Option<LogVersion>, StoreLogError> {
	let file = fs.open(path)?;
	if file.len()? < HINT_BYTES as u64 {
		return Ok(None);
	}
	let mut raw = [0u8; HINT_BYTES];
	if !read_exact(&file, 0, &mut raw)? {
		return Ok(None);
	}
	Ok(Hint::decode(&raw).map(|hint| hint.version))
}

fn publish<F: Filesystem + Create + Rename + SyncDir + Unlink>(
	fs: &F,
	path: &Path,
	version: LogVersion,
) -> Result<(), StoreLogError> {
	let staged = staging(path);
	discard(fs, &staged)?;
	let file = fs.create(&staged, HINT_BYTES as u64)?;
	write_all(&file, &staged, 0, &Hint::new(version).encode())?;
	file.sync_data()?;
	fs.rename(&staged, path)?;
	Ok(fs.sync_dir(parent(path))?)
}

fn make_dir<F: Filesystem + Mkdir + SyncDir>(fs: &F, path: &Path) -> Result<(), StoreLogError> {
	match fs.mkdir(path) {
		Ok(()) => Ok(fs.sync_dir(parent(path))?),
		Err(FsError::AlreadyExists(_)) => Ok(()),
		Err(error) => Err(error.into()),
	}
}

#[cfg(test)]
mod tests;
