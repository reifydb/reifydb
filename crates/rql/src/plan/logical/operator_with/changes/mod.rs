// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::operator_with::{ChangesWith, DeleteTo, InsertTo, UpdateTo};
use reifydb_rql_frontend::{
	ast::ast::query::{AstOperatorWith, AstOperatorWithEntry, AstOperatorWithValue},
	token::token::Token,
};
use reifydb_value::error::ValueError;

use crate::{
	error::RqlError,
	plan::logical::{
		Compiler,
		operator_with::{entries, unknown_key},
	},
};

impl<'bump> Compiler<'bump> {
	pub(crate) fn compile_changes_with(
		token: &Token<'bump>,
		with: Option<&AstOperatorWith<'bump>>,
	) -> Result<ChangesWith, ValueError> {
		let mut changes = ChangesWith::default();
		for entry in entries(with) {
			match entry.key.word() {
				Some("insert") => changes.insert = compile_insert(entry)?,
				Some("update") => compile_update(entry, &mut changes)?,
				Some("delete") => changes.delete = compile_delete(entry)?,
				_ => return Err(unknown_key(entry, "insert, update or delete")),
			}
		}
		check_changes(token, &changes)?;
		Ok(changes)
	}
}

fn compile_insert(entry: &AstOperatorWithEntry<'_>) -> Result<InsertTo, ValueError> {
	match target(entry)? {
		"insert" => Ok(InsertTo::Insert),
		"drop" => Ok(InsertTo::Drop),
		_ => Err(unknown_key(entry, "insert: insert or drop")),
	}
}

fn compile_delete(entry: &AstOperatorWithEntry<'_>) -> Result<DeleteTo, ValueError> {
	match target(entry)? {
		"delete" => Ok(DeleteTo::Delete),
		"insert" => Ok(DeleteTo::Insert),
		"drop" => Ok(DeleteTo::Drop),
		_ => Err(unknown_key(entry, "delete: delete, insert or drop")),
	}
}

fn compile_update(entry: &AstOperatorWithEntry<'_>, changes: &mut ChangesWith) -> Result<(), ValueError> {
	changes.update = match target(entry)? {
		"update" => UpdateTo::Update,
		"insert" => UpdateTo::Insert,
		"drop" => UpdateTo::Drop,
		_ => return Err(unknown_key(entry, "update: update, insert or drop")),
	};
	changes.update_on = compile_on(entry)?;
	Ok(())
}

fn target<'a>(entry: &'a AstOperatorWithEntry<'_>) -> Result<&'a str, ValueError> {
	match &entry.value {
		Some(AstOperatorWithValue::Word(token)) => Ok(token.fragment.text()),
		Some(AstOperatorWithValue::Block(settings)) => {
			let to = settings.iter().find(|setting| setting.key.word() == Some("to"));
			for setting in settings {
				if !matches!(setting.key.word(), Some("to") | Some("on")) {
					return Err(unknown_key(setting, "to or on"));
				}
			}
			match to.and_then(|to| to.value.as_ref()) {
				Some(AstOperatorWithValue::Word(token)) => Ok(token.fragment.text()),
				_ => Err(unknown_key(entry, "a block with `to`, such as { to: insert }")),
			}
		}
		_ => Err(unknown_key(entry, "a word such as drop, or a block with `to`")),
	}
}

fn compile_on(entry: &AstOperatorWithEntry<'_>) -> Result<Vec<String>, ValueError> {
	let Some(AstOperatorWithValue::Block(settings)) = &entry.value else {
		return Ok(Vec::new());
	};
	let Some(on) = settings.iter().find(|setting| setting.key.word() == Some("on")) else {
		return Ok(Vec::new());
	};
	let Some(AstOperatorWithValue::Block(columns)) = &on.value else {
		return Err(unknown_key(on, "a block of columns, such as on: { slot }"));
	};
	if columns.is_empty() {
		return Err(unknown_key(on, "at least one column in on: { ... }"));
	}
	columns.iter()
		.map(|column| match (column.key.word(), &column.value) {
			(Some(name), None) => Ok(name.to_string()),
			_ => Err(unknown_key(column, "a plain column name")),
		})
		.collect()
}

fn check_changes(token: &Token<'_>, changes: &ChangesWith) -> Result<(), ValueError> {
	let refuse = |reason: &str| -> Result<(), ValueError> {
		Err(RqlError::ChangesWithRefused {
			reason: reason.to_string(),
			fragment: token.fragment.to_owned(),
		}
		.into())
	};
	if !changes.update_on.is_empty() && changes.update != UpdateTo::Insert {
		return refuse("`on` needs update `to: insert`, otherwise downstream keeps stale values");
	}
	if changes.insert == InsertTo::Insert
		&& changes.update == UpdateTo::Update
		&& changes.delete == DeleteTo::Delete
	{
		return refuse("every change stays as it is, so the operator would do nothing");
	}
	if changes.insert == InsertTo::Drop && changes.update == UpdateTo::Drop && changes.delete == DeleteTo::Drop {
		return refuse("every change is dropped, so the operator would never emit");
	}
	if changes.update == UpdateTo::Update && changes.insert != InsertTo::Insert {
		return refuse("update `update` needs insert `insert`, otherwise downstream never saw the row");
	}
	if changes.delete == DeleteTo::Delete
		&& (changes.insert != InsertTo::Insert || changes.update != UpdateTo::Update)
	{
		return refuse(
			"delete `delete` needs insert `insert` and update `update`, otherwise downstream holds a different row",
		);
	}
	Ok(())
}

#[cfg(test)]
mod tests;
