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
pub mod sources;
const INTERN_CAP: usize = 4096;

thread_local! {
	static INTERN: RefCell<HashMap<Arc<str>, ()>> = RefCell::new(HashMap::new());
}

fn intern(text: &str) -> Arc<str> {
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
			} => text,
		}
	}

	pub fn line(&self) -> StatementLine {
		match self {
			Fragment::Statement {
				line,
				..
			} => *line,
			_ => StatementLine(1),
		}
	}

	pub fn column(&self) -> StatementColumn {
		match self {
			Fragment::Statement {
				column,
				..
			} => *column,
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
		}
	}

	pub fn with_text(&self, text: impl AsRef<str>) -> Fragment {
		match self {
			Fragment::Statement {
				line,
				column,
				..
			} => Fragment::statement(text, line.0, column.0),
			Fragment::Internal {
				..
			}
			| Fragment::None => Fragment::Internal {
				text: Arc::from(text.as_ref()),
			},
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

	pub fn merge_all(fragments: impl IntoIterator<Item = Fragment>) -> Fragment {
		let mut fragments: Vec<Fragment> = fragments.into_iter().collect();
		assert!(!fragments.is_empty());

		fragments.sort();

		if let Some(merged) = Self::merge_ranges(&fragments) {
			return merged;
		}

		let mut text = String::with_capacity(fragments.iter().map(|f| f.text().len()).sum());
		for fragment in &fragments {
			text.push_str(fragment.text());
		}

		match &fragments[0] {
			Fragment::None => Fragment::None,
			Fragment::Statement {
				line,
				column,
				..
			} => Fragment::statement(text, line.0, column.0),
			Fragment::Internal {
				..
			} => Fragment::Internal {
				text: Arc::from(text),
			},
		}
	}

	fn merge_ranges(fragments: &[Fragment]) -> Option<Fragment> {
		let Fragment::Statement {
			source: shared,
			line,
			column,
			..
		} = &fragments[0]
		else {
			return None;
		};
		let mut first = u32::MAX..0;
		let mut last = 0..0;
		for fragment in fragments {
			let Fragment::Statement {
				source,
				range,
				..
			} = fragment
			else {
				return None;
			};
			if !Arc::ptr_eq(source, shared) {
				return None;
			}
			if range.start < first.start {
				first = range.clone();
			}
			if range.end >= last.end {
				last = range.clone();
			}
		}
		let bytes = shared.as_bytes();
		let quoted = |range: &Range<u32>| {
			let (start, end) = (range.start as usize, range.end as usize);
			start > 0
				&& end < bytes.len() && matches!(bytes[start - 1], b'"' | b'\'')
				&& bytes[end] == bytes[start - 1]
		};
		let mut column = *column;
		let mut start = first.start;
		if quoted(&first) {
			start -= 1;
			column = StatementColumn(column.0.saturating_sub(1));
		}
		let end = if quoted(&last) {
			last.end + 1
		} else {
			last.end
		};
		let (balanced_start, balanced_end) = balance(bytes, start as usize, end as usize);
		let mut line = *line;
		if balanced_start < start as usize {
			let between = &shared[balanced_start..start as usize];
			let newlines = between.matches('\n').count() as u32;
			if newlines == 0 {
				column = StatementColumn(column.0.saturating_sub(between.chars().count() as u32));
			} else {
				line = StatementLine(line.0.saturating_sub(newlines));
				let line_start = shared[..balanced_start].rfind('\n').map_or(0, |newline| newline + 1);
				column = StatementColumn(shared[line_start..balanced_start].chars().count() as u32 + 1);
			}
		}
		Some(Fragment::Statement {
			source: shared.clone(),
			range: balanced_start as u32..balanced_end as u32,
			line,
			column,
		})
	}

	pub fn fragment(&self) -> &str {
		self.text()
	}
}

fn balance(bytes: &[u8], start: usize, end: usize) -> (usize, usize) {
	let mut open = 0usize;
	let mut unopened = 0usize;
	let mut i = start;
	while i < end {
		match bytes[i] {
			b'"' | b'\'' => i = skip_forward(bytes, i),
			b'(' | b'[' | b'{' => open += 1,
			b')' | b']' | b'}' if open > 0 => open -= 1,
			b')' | b']' | b'}' => unopened += 1,
			_ => {}
		}
		i += 1;
	}

	let mut balanced_end = end;
	let mut i = end;
	while open > 0 && i < bytes.len() {
		match bytes[i] {
			b'"' | b'\'' => i = skip_forward(bytes, i),
			b'(' | b'[' | b'{' => open += 1,
			b')' | b']' | b'}' => open -= 1,
			_ => {}
		}
		i += 1;
		if open == 0 {
			balanced_end = i;
		}
	}

	let mut balanced_start = start;
	let mut i = start;
	while unopened > 0 && i > 0 {
		i -= 1;
		match bytes[i] {
			b'"' | b'\'' => i = skip_backward(bytes, i),
			b')' | b']' | b'}' => unopened += 1,
			b'(' | b'[' | b'{' => {
				unopened -= 1;
				if unopened == 0 {
					balanced_start = i;
					if bytes[i] == b'(' {
						while balanced_start > 0
							&& (bytes[balanced_start - 1].is_ascii_alphanumeric()
								|| matches!(bytes[balanced_start - 1], b'_' | b':'))
						{
							balanced_start -= 1;
						}
					}
				}
			}
			_ => {}
		}
	}

	(balanced_start, balanced_end)
}

fn skip_forward(bytes: &[u8], quote: usize) -> usize {
	let mut i = quote + 1;
	while i < bytes.len() && bytes[i] != bytes[quote] {
		i += 1;
	}
	i.min(bytes.len().saturating_sub(1))
}

fn skip_backward(bytes: &[u8], quote: usize) -> usize {
	let mut i = quote;
	while i > 0 {
		i -= 1;
		if bytes[i] == bytes[quote] {
			return i;
		}
	}
	0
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
