// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	error::Error,
	ffi::OsStr,
	fs,
	path::{Component, Path, PathBuf},
	process::Command,
};

const ROOTS: [&str; 3] = ["crates", "bin", "pkg"];

const SKIPPED: [&str; 2] = ["target", "node_modules"];

pub(crate) fn all(root: &Path) -> Result<Vec<PathBuf>, Box<dyn Error>> {
	let mut found = Vec::new();
	for name in ROOTS {
		all_visit(&root.join(name), &mut found)?;
	}
	found.sort();
	Ok(found)
}

fn all_visit(directory: &Path, found: &mut Vec<PathBuf>) -> Result<(), Box<dyn Error>> {
	let entries = fs::read_dir(directory).map_err(|error| format!("{}: {error}", directory.display()))?;
	for entry in entries {
		let entry = entry?;
		let path = entry.path();
		let kind = entry.file_type()?;
		if kind.is_dir() {
			all_visit_directory(&path, found)?;
			continue;
		}
		if path.is_rust() {
			found.push(path);
		}
	}
	Ok(())
}

fn all_visit_directory(directory: &Path, found: &mut Vec<PathBuf>) -> Result<(), Box<dyn Error>> {
	if directory.is_skipped() {
		return Ok(());
	}
	all_visit(directory, found)
}

pub(crate) fn changed(root: &Path) -> Result<Vec<PathBuf>, Box<dyn Error>> {
	let mut names = changed_git(root, &["diff", "--name-only", "--diff-filter=d", "@{upstream}"])?;
	names.push_str(&changed_git(root, &["ls-files", "--others", "--exclude-standard"])?);
	let mut found: Vec<PathBuf> =
		names.lines().map(Path::new).filter(RustFile::is_tracked_source).map(|path| root.join(path)).collect();
	found.sort();
	found.dedup();
	Ok(found)
}

fn changed_git(root: &Path, arguments: &[&str]) -> Result<String, Box<dyn Error>> {
	let output = Command::new("git").current_dir(root).args(arguments).output()?;
	let is_failed = !output.status.success();
	if is_failed {
		return Err(format!("git {arguments:?}: {}", String::from_utf8_lossy(&output.stderr)).into());
	}
	Ok(String::from_utf8(output.stdout)?)
}

trait RustFile {
	fn is_rust(&self) -> bool;
	fn is_tracked_source(&self) -> bool;
}

impl RustFile for Path {
	fn is_rust(&self) -> bool {
		self.extension() == Some(OsStr::new("rs"))
	}

	fn is_tracked_source(&self) -> bool {
		let rooted = ROOTS.iter().any(|root| self.starts_with(root));
		rooted && self.is_rust() && !self.components().any(DirectoryName::is_skipped)
	}
}

impl<T> RustFile for &T
where
	T: RustFile + ?Sized,
{
	fn is_rust(&self) -> bool {
		(**self).is_rust()
	}

	fn is_tracked_source(&self) -> bool {
		(**self).is_tracked_source()
	}
}

trait DirectoryName {
	fn is_skipped(self) -> bool;
}

impl DirectoryName for Component<'_> {
	fn is_skipped(self) -> bool {
		let name = self.as_os_str().to_string_lossy();
		name.starts_with('.') || SKIPPED.contains(&name.as_ref())
	}
}

trait Directory {
	fn is_skipped(&self) -> bool;
}

impl Directory for Path {
	fn is_skipped(&self) -> bool {
		self.components().next_back().is_some_and(DirectoryName::is_skipped)
	}
}

#[cfg(test)]
mod tests;
