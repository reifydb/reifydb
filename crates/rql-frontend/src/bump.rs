// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{cell::RefCell, sync::Arc};

use reifydb_value::fragment::{Fragment, StatementColumn, StatementLine};

pub type Bump = bumpalo::Bump;
pub type BumpBox<'b, T> = bumpalo::boxed::Box<'b, T>;
pub type BumpVec<'b, T> = bumpalo::collections::Vec<'b, T>;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum BumpFragment<'bump> {
	#[default]
	None,
	Statement {
		source: &'bump Arc<str>,
		text: &'bump str,
		offset: usize,
		source_end: usize,
		line: StatementLine,
		column: StatementColumn,
	},
	Derived {
		text: &'bump str,
		line: StatementLine,
		column: StatementColumn,
	},
	Internal {
		text: &'bump str,
	},
}

impl<'bump> BumpFragment<'bump> {
	pub fn internal(bump: &'bump Bump, text: &str) -> Self {
		BumpFragment::Internal {
			text: bump.alloc_str(text),
		}
	}

	pub fn derived(bump: &'bump Bump, text: &str, line: StatementLine, column: StatementColumn) -> Self {
		BumpFragment::Derived {
			text: bump.alloc_str(text),
			line,
			column,
		}
	}

	pub fn source(&self) -> Option<&'bump Arc<str>> {
		match self {
			BumpFragment::Statement {
				source,
				..
			} => Some(source),
			_ => None,
		}
	}

	pub fn offset(&self) -> usize {
		match self {
			BumpFragment::Statement {
				offset,
				..
			} => *offset,
			_ => 0,
		}
	}

	pub fn source_end(&self) -> usize {
		match self {
			BumpFragment::Statement {
				source_end,
				..
			} => *source_end,
			_ => 0,
		}
	}

	pub fn text(&self) -> &str {
		match self {
			BumpFragment::None => "",
			BumpFragment::Statement {
				text,
				..
			}
			| BumpFragment::Derived {
				text,
				..
			} => text,
			BumpFragment::Internal {
				text,
			} => text,
		}
	}

	pub fn line(&self) -> StatementLine {
		match self {
			BumpFragment::Statement {
				line,
				..
			}
			| BumpFragment::Derived {
				line,
				..
			} => *line,
			_ => StatementLine(1),
		}
	}

	pub fn column(&self) -> StatementColumn {
		match self {
			BumpFragment::Statement {
				column,
				..
			}
			| BumpFragment::Derived {
				column,
				..
			} => *column,
			_ => StatementColumn(0),
		}
	}

	pub fn to_owned(&self) -> Fragment {
		match self {
			BumpFragment::None => Fragment::None,
			BumpFragment::Statement {
				source,
				text,
				line,
				column,
				..
			} => {
				let start = (text.as_ptr() as usize)
					.checked_sub(source.as_ptr() as usize)
					.filter(|start| start + text.len() <= source.len())
					.expect("a statement fragment's text lies inside its source");
				Fragment::Statement {
					source: Arc::clone(source),
					range: start as u32..(start + text.len()) as u32,
					line: *line,
					column: *column,
				}
			}
			BumpFragment::Derived {
				text,
				line,
				column,
			} => Fragment::statement(text, line.0, column.0),
			BumpFragment::Internal {
				text,
			} => Fragment::Internal {
				text: Arc::from(*text),
			},
		}
	}
}

pub struct Sources {
	list: RefCell<Vec<Box<Arc<str>>>>,
}

impl Sources {
	pub fn new() -> Self {
		Sources {
			list: RefCell::new(Vec::new()),
		}
	}

	pub fn add(&self, text: &str) -> &Arc<str> {
		let boxed = Box::new(Arc::<str>::from(text));
		let pointer: *const Arc<str> = &*boxed;
		self.list.borrow_mut().push(boxed);
		// SAFETY: boxes are never removed before `self` drops, so the heap address outlives the borrow.
		unsafe { &*pointer }
	}
}
