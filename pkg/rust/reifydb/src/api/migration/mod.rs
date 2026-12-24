// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	fs,
	path::{Path, PathBuf},
};

use reifydb_model::internal_error;
use reifydb_value::error::ValueError;

const RQL_EXTENSION: &str = ".rql";

#[derive(Debug, Clone)]
pub struct Migration {
	pub name: String,
	pub body: String,
	pub rollback_body: Option<String>,
}

impl Migration {
	pub fn new(name: impl Into<String>, statements: Vec<impl Into<String>>) -> Self {
		let body = statements.into_iter().map(|s| s.into()).collect::<Vec<_>>().join(";\n");
		Self {
			name: name.into(),
			body,
			rollback_body: None,
		}
	}

	pub fn with_rollback(
		name: impl Into<String>,
		statements: Vec<impl Into<String>>,
		rollback_statements: Vec<impl Into<String>>,
	) -> Self {
		let body = statements.into_iter().map(|s| s.into()).collect::<Vec<_>>().join(";\n");
		let rollback_body = rollback_statements.into_iter().map(|s| s.into()).collect::<Vec<_>>().join(";\n");
		Self {
			name: name.into(),
			body,
			rollback_body: Some(rollback_body),
		}
	}
}

#[derive(Debug, Clone)]
pub enum MigrationStatement {
	Wrapped {
		name: String,
		body: String,
		rollback_body: Option<String>,
	},
	Raw(String),
}

impl From<Migration> for MigrationStatement {
	fn from(m: Migration) -> Self {
		MigrationStatement::Wrapped {
			name: m.name,
			body: m.body,
			rollback_body: m.rollback_body,
		}
	}
}

#[derive(Debug, Clone)]
pub enum MigrationSource {
	List(Vec<Migration>),
	Directory(PathBuf),
	Multiple(Vec<MigrationSource>),
}

impl MigrationSource {
	pub fn resolve(self) -> Result<Vec<MigrationStatement>, ValueError> {
		match self {
			MigrationSource::List(migrations) => {
				Ok(migrations.into_iter().map(MigrationStatement::from).collect())
			}
			MigrationSource::Directory(path) => load_directory(&path),
			MigrationSource::Multiple(sources) => {
				let mut out = Vec::new();
				for s in sources {
					out.extend(s.resolve()?);
				}
				Ok(out)
			}
		}
	}
}

impl From<Vec<Migration>> for MigrationSource {
	fn from(migrations: Vec<Migration>) -> Self {
		MigrationSource::List(migrations)
	}
}

impl From<Migration> for MigrationSource {
	fn from(migration: Migration) -> Self {
		MigrationSource::List(vec![migration])
	}
}

impl From<PathBuf> for MigrationSource {
	fn from(path: PathBuf) -> Self {
		MigrationSource::Directory(path)
	}
}

impl From<&Path> for MigrationSource {
	fn from(path: &Path) -> Self {
		MigrationSource::Directory(path.to_path_buf())
	}
}

impl From<&str> for MigrationSource {
	fn from(path: &str) -> Self {
		MigrationSource::Directory(PathBuf::from(path))
	}
}

impl From<String> for MigrationSource {
	fn from(path: String) -> Self {
		MigrationSource::Directory(PathBuf::from(path))
	}
}

fn load_directory(path: &Path) -> Result<Vec<MigrationStatement>, ValueError> {
	let entries = fs::read_dir(path)
		.map_err(|e| internal_error!("failed to read migration directory `{}`: {}", path.display(), e))?;

	let mut files: Vec<(String, PathBuf)> = Vec::new();

	for entry in entries {
		let entry = entry.map_err(|e| internal_error!("failed to enumerate `{}`: {}", path.display(), e))?;

		let metadata = entry
			.metadata()
			.map_err(|e| internal_error!("failed to stat `{}`: {}", entry.path().display(), e))?;
		if !metadata.is_file() {
			continue;
		}

		let file_name = entry.file_name();
		let file_name = match file_name.to_str() {
			Some(s) => s.to_string(),
			None => {
				return Err(internal_error!(
					"migration file `{}` has a non-UTF-8 name",
					entry.path().display()
				));
			}
		};

		if !file_name.ends_with(RQL_EXTENSION) || file_name == RQL_EXTENSION {
			continue;
		}

		files.push((file_name, entry.path()));
	}

	files.sort_by(|a, b| a.0.cmp(&b.0));

	let mut out = Vec::with_capacity(files.len());
	for (_, file_path) in &files {
		let content = fs::read_to_string(file_path)
			.map_err(|e| internal_error!("failed to read `{}`: {}", file_path.display(), e))?;
		out.push(MigrationStatement::Raw(content));
	}

	Ok(out)
}

#[cfg(test)]
mod tests;
