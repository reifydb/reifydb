// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	cell::RefCell,
	cmp::Ordering,
	collections::HashMap,
	fmt,
	fmt::{Display, Formatter},
	hash::{Hash, Hasher},
	ops::{Deref, Range},
	sync::Arc,
};

use serde::{
	Deserialize, Serialize, Serializer,
	ser::{self, SerializeStructVariant},
};

mod deserialize;
pub mod map;
mod merge;
pub mod sources;
const INTERN_CAP: usize = 4096;
const INTERN_TEXT_BYTES_MAX: usize = 256;

thread_local! {
	static INTERN: RefCell<HashMap<Arc<str>, ()>> = RefCell::new(HashMap::new());
}

fn intern(text: &str) -> Arc<str> {
	if text.len() > INTERN_TEXT_BYTES_MAX {
		return Arc::from(text);
	}
	INTERN.with(|table| {
		let mut guard = table.borrow_mut();
		if let Some((existing, _)) = guard.get_key_value(text) {
			return existing.clone();
		}
		if guard.len() >= INTERN_CAP {
			return Arc::from(text);
		}
		let arc: Arc<str> = Arc::from(text);
		guard.insert(arc.clone(), ());
		arc
	})
}

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StatementColumn(pub u32);

impl Deref for StatementColumn {
	type Target = u32;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl PartialEq<i32> for StatementColumn {
	fn eq(&self, other: &i32) -> bool {
		self.0 == *other as u32
	}
}

#[repr(transparent)]
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct StatementLine(pub u32);

impl Deref for StatementLine {
	type Target = u32;

	fn deref(&self) -> &Self::Target {
		&self.0
	}
}

impl PartialEq<i32> for StatementLine {
	fn eq(&self, other: &i32) -> bool {
		self.0 == *other as u32
	}
}

#[derive(Debug, Clone)]
pub struct Origin {
	pub source: Arc<str>,
	pub range: Range<u32>,
	pub line: StatementLine,
	pub column: StatementColumn,
}

#[derive(Clone, Default)]
pub enum Fragment {
	#[default]
	None,

	Statement {
		source: Arc<str>,
		range: Range<u32>,
		line: StatementLine,
		column: StatementColumn,
	},

	Internal {
		text: Arc<str>,
	},

	Derived {
		text: Arc<str>,
		origin: Arc<Origin>,
	},
}

impl Fragment {
	pub fn text(&self) -> &str {
		match self {
			Fragment::None => "",
			Fragment::Statement {
				source,
				range,
				..
			} => &source[range.start as usize..range.end as usize],
			Fragment::Internal {
				text,
			}
			| Fragment::Derived {
				text,
				..
			} => text,
		}
	}

	pub fn line(&self) -> StatementLine {
		match self {
			Fragment::Statement {
				line,
				..
			} => *line,
			Fragment::Derived {
				origin,
				..
			} => origin.line,
			_ => StatementLine(1),
		}
	}

	pub fn column(&self) -> StatementColumn {
		match self {
			Fragment::Statement {
				column,
				..
			} => *column,
			Fragment::Derived {
				origin,
				..
			} => origin.column,
			_ => StatementColumn(0),
		}
	}

	pub fn sub_fragment(&self, offset: usize, length: usize) -> Fragment {
		let text = self.text();
		let start = offset.min(text.len());
		let end = offset.saturating_add(length).min(text.len());

		match self {
			Fragment::None => Fragment::None,
			Fragment::Statement {
				source,
				range,
				line,
				column,
			} => Fragment::Statement {
				source: source.clone(),
				range: range.start + start as u32..range.start + end as u32,
				line: *line,
				column: StatementColumn(column.0 + offset as u32),
			},
			Fragment::Internal {
				..
			} => Fragment::Internal {
				text: Arc::from(&text[start..end]),
			},
			Fragment::Derived {
				origin,
				..
			} => Fragment::Derived {
				text: Arc::from(&text[start..end]),
				origin: Arc::new(Origin {
					column: StatementColumn(origin.column.0 + offset as u32),
					..Origin::clone(origin)
				}),
			},
		}
	}

	pub fn with_text(&self, text: impl AsRef<str>) -> Fragment {
		Fragment::derived(text, self)
	}

	pub fn into_statement(self) -> Fragment {
		match self {
			Fragment::Derived {
				text,
				origin,
			} => Fragment::Statement {
				range: 0..text.len() as u32,
				source: text,
				line: origin.line,
				column: origin.column,
			},
			other => other,
		}
	}
}

impl Fragment {
	pub fn internal(text: impl AsRef<str>) -> Self {
		Fragment::Internal {
			text: intern(text.as_ref()),
		}
	}

	pub fn testing(text: impl AsRef<str>) -> Self {
		Self::statement(text, 1, 0)
	}

	pub fn testing_empty() -> Self {
		Self::testing("")
	}

	pub fn fragment(&self) -> &str {
		self.text()
	}
}

impl AsRef<str> for Fragment {
	fn as_ref(&self) -> &str {
		self.text()
	}
}

impl Display for Fragment {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		Display::fmt(self.text(), f)
	}
}

impl fmt::Debug for Fragment {
	fn fmt(&self, f: &mut Formatter<'_>) -> fmt::Result {
		match self {
			Fragment::None => f.write_str("None"),
			Fragment::Statement {
				range,
				line,
				column,
				..
			} => f.debug_struct("Statement")
				.field("text", &self.text())
				.field("range", range)
				.field("line", line)
				.field("column", column)
				.finish(),
			Fragment::Internal {
				text,
			} => f.debug_struct("Internal").field("text", text).finish(),
			Fragment::Derived {
				text,
				origin,
			} => f.debug_struct("Derived")
				.field("text", text)
				.field("line", &origin.line)
				.field("column", &origin.column)
				.finish(),
		}
	}
}

impl PartialOrd for Fragment {
	fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
		Some(self.cmp(other))
	}
}

impl Ord for Fragment {
	fn cmp(&self, other: &Self) -> Ordering {
		self.line().cmp(&other.line()).then(self.column().cmp(&other.column()))
	}
}

impl PartialEq for Fragment {
	fn eq(&self, other: &Self) -> bool {
		self.text() == other.text()
	}
}

impl Eq for Fragment {}

impl Hash for Fragment {
	fn hash<H: Hasher>(&self, state: &mut H) {
		self.text().hash(state)
	}
}

impl Serialize for Fragment {
	fn serialize<S>(&self, serializer: S) -> Result<S::Ok, S::Error>
	where
		S: Serializer,
	{
		match self {
			Fragment::None => serializer.serialize_unit_variant("Fragment", 0, "None"),
			Fragment::Statement {
				source,
				range,
				line,
				column,
			} => {
				let source_id = sources::source_id(source)
					.ok_or_else(|| ser::Error::custom("fragment serialized outside WithSources"))?;
				let mut state = serializer.serialize_struct_variant("Fragment", 1, "Statement", 4)?;
				state.serialize_field("source_id", &source_id)?;
				state.serialize_field("range", range)?;
				state.serialize_field("line", line)?;
				state.serialize_field("column", column)?;
				state.end()
			}
			Fragment::Internal {
				text,
			} => {
				let mut state = serializer.serialize_struct_variant("Fragment", 2, "Internal", 1)?;
				state.serialize_field("text", &**text)?;
				state.end()
			}
			Fragment::Derived {
				text,
				..
			} => {
				let source_id = sources::source_id(text)
					.ok_or_else(|| ser::Error::custom("fragment serialized outside WithSources"))?;
				let mut state = serializer.serialize_struct_variant("Fragment", 1, "Statement", 4)?;
				state.serialize_field("source_id", &source_id)?;
				state.serialize_field("range", &(0..text.len() as u32))?;
				state.serialize_field("line", &self.line())?;
				state.serialize_field("column", &self.column())?;
				state.end()
			}
		}
	}
}

impl From<String> for Fragment {
	fn from(s: String) -> Self {
		Fragment::Internal {
			text: Arc::from(s),
		}
	}
}

impl From<&str> for Fragment {
	fn from(s: &str) -> Self {
		Fragment::Internal {
			text: Arc::from(s),
		}
	}
}

impl Fragment {
	pub fn statement(text: impl AsRef<str>, line: u32, column: u32) -> Self {
		let source: Arc<str> = Arc::from(text.as_ref());
		Fragment::Statement {
			range: 0..source.len() as u32,
			source,
			line: StatementLine(line),
			column: StatementColumn(column),
		}
	}

	pub fn derived(text: impl AsRef<str>, origin: &Fragment) -> Self {
		let text: Arc<str> = Arc::from(text.as_ref());
		match origin {
			Fragment::Statement {
				source,
				range,
				line,
				column,
			} => Fragment::Derived {
				text,
				origin: Arc::new(Origin {
					source: source.clone(),
					range: range.clone(),
					line: *line,
					column: *column,
				}),
			},
			Fragment::Derived {
				origin,
				..
			} => Fragment::Derived {
				text,
				origin: origin.clone(),
			},
			Fragment::Internal {
				..
			}
			| Fragment::None => Fragment::Internal {
				text,
			},
		}
	}

	pub fn none() -> Self {
		Fragment::None
	}
}

impl PartialEq<str> for Fragment {
	fn eq(&self, other: &str) -> bool {
		self.text() == other
	}
}

impl PartialEq<&str> for Fragment {
	fn eq(&self, other: &&str) -> bool {
		self.text() == *other
	}
}

impl PartialEq<String> for Fragment {
	fn eq(&self, other: &String) -> bool {
		self.text() == other.as_str()
	}
}

impl PartialEq<String> for &Fragment {
	fn eq(&self, other: &String) -> bool {
		self.text() == other.as_str()
	}
}

pub trait LazyFragment {
	fn fragment(&self) -> Fragment;
}

impl<F> LazyFragment for F
where
	F: Fn() -> Fragment,
{
	fn fragment(&self) -> Fragment {
		self()
	}
}

impl LazyFragment for &Fragment {
	fn fragment(&self) -> Fragment {
		(*self).clone()
	}
}

impl LazyFragment for Fragment {
	fn fragment(&self) -> Fragment {
		self.clone()
	}
}

#[cfg(test)]
mod tests;
