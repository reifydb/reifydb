// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::{LexError, LineColumn, Literal, Span, TokenStream, TokenTree};
use syn::Lit;

const LICENSE_MARKERS: &[&str] = &["SPDX-License-Identifier", "Copyright"];
const SAFETY_MARKER: &str = "SAFETY:";
const SAFETY_REACH: usize = 2;
const LINE_OPENER: &str = "//";
const BLOCK_OPENER: &str = "/*";
const BLOCK_CLOSER: &str = "*/";

pub(crate) struct Comment {
	pub(crate) line: usize,
	pub(crate) last_line: usize,
	pub(crate) text: String,
	pub(crate) next_line: Option<usize>,
	pub(crate) leading: bool,
	pub(crate) trailing: bool,
	pub(crate) joins_previous: bool,
}

pub(crate) struct Run {
	pub(crate) line: usize,
	pub(crate) last_line: usize,
}

pub(crate) struct Text {
	pub(crate) line: usize,
	pub(crate) text: String,
}

pub(crate) struct Scan {
	pub(crate) comments: Vec<Comment>,
	pub(crate) strings: Vec<Text>,
	pub(crate) unsafe_lines: Vec<usize>,
}

struct Lines<'text> {
	text: &'text str,
	starts: Vec<usize>,
}

struct Leaves<'text> {
	lines: &'text Lines<'text>,
	tokens: Vec<Token>,
	strings: Vec<Text>,
	unsafe_lines: Vec<usize>,
}

struct Token {
	start: usize,
	end: usize,
	line: usize,
	last_line: usize,
}

struct Gap {
	start: usize,
	end: usize,
	previous_line: Option<usize>,
	next_line: Option<usize>,
}

struct Piece {
	start: usize,
	end: usize,
}

pub(crate) fn scan(text: &str) -> Result<Scan, LexError> {
	let stream: TokenStream = text.parse()?;
	let lines = Lines::new(text);
	let mut leaves = Leaves {
		lines: &lines,
		tokens: Vec::new(),
		strings: Vec::new(),
		unsafe_lines: Vec::new(),
	};
	leaves.collect(stream);
	let mut comments = Vec::new();
	for gap in scan_gaps(&leaves.tokens, text.len()) {
		comments.extend(lines.comments(&gap));
	}
	Ok(Scan {
		comments,
		strings: leaves.strings,
		unsafe_lines: leaves.unsafe_lines,
	})
}

fn scan_gaps(tokens: &[Token], end: usize) -> Vec<Gap> {
	let mut gaps = Vec::new();
	let mut cursor = 0;
	let mut previous_line = None;
	for token in tokens {
		if token.starts_after(cursor) {
			gaps.push(Gap {
				start: cursor,
				end: token.start,
				previous_line,
				next_line: Some(token.line),
			});
		}
		if token.ends_by(cursor) {
			continue;
		}
		cursor = token.end;
		previous_line = Some(token.last_line);
	}
	let has_tail = end > cursor;
	if has_tail {
		gaps.push(Gap {
			start: cursor,
			end,
			previous_line,
			next_line: None,
		});
	}
	gaps
}

fn piece_block_length(text: &str) -> usize {
	let mut depth: usize = 0;
	let mut cursor = 0;
	while is_inside(text, cursor) {
		let rest = &text[cursor..];
		if rest.starts_with(BLOCK_OPENER) {
			depth += 1;
			cursor += BLOCK_OPENER.len();
			continue;
		}
		if is_plain_text(rest) {
			cursor += rest.chars().next().map_or(1, char::len_utf8);
			continue;
		}
		depth -= 1;
		cursor += BLOCK_CLOSER.len();
		let is_closed = depth == 0;
		if is_closed {
			return cursor;
		}
	}
	text.len()
}

fn is_inside(text: &str, cursor: usize) -> bool {
	cursor < text.len()
}

fn is_plain_text(rest: &str) -> bool {
	!rest.starts_with(BLOCK_CLOSER)
}

fn is_unmarked(body: &str) -> bool {
	!body.starts_with(SAFETY_MARKER)
}

fn starts_by(start: usize, offset: usize) -> bool {
	start <= offset
}

impl Comment {
	fn is_joined_by(&self, gap: &Gap, line: usize) -> bool {
		let trailing = gap.previous_line == Some(line);
		!trailing && !self.trailing && line <= self.last_line + 1
	}

	fn is_standalone(&self) -> bool {
		!self.trailing
	}
}

impl Run {
	pub(crate) fn is_multiline(&self) -> bool {
		self.last_line > self.line
	}
}

impl Token {
	fn starts_after(&self, cursor: usize) -> bool {
		self.start > cursor
	}

	fn ends_by(&self, cursor: usize) -> bool {
		self.end <= cursor
	}
}

impl Scan {
	pub(crate) fn runs(&self, is_exempt: fn(&Scan, &Comment) -> bool) -> Vec<Run> {
		let mut runs: Vec<Run> = Vec::new();
		let mut open = false;
		for comment in &self.comments {
			if is_exempt(self, comment) {
				open = false;
				continue;
			}
			let extends = open && comment.joins_previous;
			match runs.last_mut() {
				Some(run) if extends => run.last_line = comment.last_line,
				_ => runs.push(Run {
					line: comment.line,
					last_line: comment.last_line,
				}),
			}
			open = true;
		}
		runs
	}

	pub(crate) fn is_license(&self, comment: &Comment) -> bool {
		comment.leading && LICENSE_MARKERS.iter().any(|marker| comment.text.contains(marker))
	}

	pub(crate) fn is_source_exempt(&self, comment: &Comment) -> bool {
		self.is_license(comment) || self.is_safety(comment)
	}

	fn is_safety(&self, comment: &Comment) -> bool {
		let body = comment.text.trim_start_matches('/').trim_start();
		if is_unmarked(body) {
			return false;
		}
		let last = comment.next_line.unwrap_or(comment.last_line) + SAFETY_REACH;
		self.unsafe_lines.iter().any(|line| (comment.line..=last).contains(line))
	}
}

impl<'text> Lines<'text> {
	fn new(text: &'text str) -> Lines<'text> {
		let mut starts = vec![0];
		starts.extend(text.match_indices('\n').map(|(index, _)| index + 1));
		Lines {
			text,
			starts,
		}
	}

	fn offset(&self, at: LineColumn) -> usize {
		let start = self.starts[at.line - 1];
		match self.text[start..].char_indices().nth(at.column) {
			Some((index, _)) => start + index,
			None => self.text.len(),
		}
	}

	fn line_of(&self, offset: usize) -> usize {
		self.starts.partition_point(|start| starts_by(*start, offset))
	}

	fn comments(&self, gap: &Gap) -> Vec<Comment> {
		let mut comments: Vec<Comment> = Vec::new();
		let mut cursor = gap.start;
		while let Some(piece) = self.piece(cursor, gap.end) {
			cursor = piece.end;
			let line = self.line_of(piece.start);
			let last_line = self.line_of(piece.end - 1);
			let trailing = gap.previous_line == Some(line);
			let text = &self.text[piece.start..piece.end];
			let open = comments.last_mut().filter(|open| open.is_joined_by(gap, line));
			if let Some(open) = open {
				open.last_line = last_line;
				open.text.push('\n');
				open.text.push_str(text);
				continue;
			}
			comments.push(Comment {
				line,
				last_line,
				text: text.to_string(),
				next_line: gap.next_line,
				leading: gap.previous_line.is_none(),
				trailing,
				joins_previous: !trailing && comments.last().is_some_and(Comment::is_standalone),
			});
		}
		comments
	}

	fn piece(&self, start: usize, end: usize) -> Option<Piece> {
		let gap = &self.text[start..end];
		let block = gap.find(BLOCK_OPENER);
		let opener = gap.find(LINE_OPENER).into_iter().chain(block).min()?;
		let rest = &gap[opener..];
		let length = match block == Some(opener) {
			true => piece_block_length(rest),
			false => rest.find('\n').unwrap_or(rest.len()),
		};
		Some(Piece {
			start: start + opener,
			end: start + opener + length,
		})
	}
}

impl Leaves<'_> {
	fn collect(&mut self, stream: TokenStream) {
		for tree in stream {
			match tree {
				TokenTree::Group(group) => {
					self.push(group.span_open());
					self.collect(group.stream());
					self.push(group.span_close());
				}
				TokenTree::Ident(ident) => {
					let is_unsafe = ident == "unsafe";
					if is_unsafe {
						self.unsafe_lines.push(ident.span().start().line);
					}
					self.push(ident.span());
				}
				TokenTree::Literal(literal) => {
					self.push_string(&literal);
					self.push(literal.span());
				}
				other => self.push(other.span()),
			}
		}
	}

	fn push_string(&mut self, literal: &Literal) {
		let text = match Lit::new(literal.clone()) {
			Lit::Str(string) => string.value(),
			Lit::ByteStr(string) => String::from_utf8_lossy(&string.value()).into_owned(),
			_ => return,
		};
		self.strings.push(Text {
			line: literal.span().start().line,
			text,
		});
	}

	fn push(&mut self, span: Span) {
		self.tokens.push(Token {
			start: self.lines.offset(span.start()),
			end: self.lines.offset(span.end()),
			line: span.start().line,
			last_line: span.end().line,
		});
	}
}

#[cfg(test)]
mod tests;
