// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use proc_macro2::{Group, Ident, LexError, LineColumn, Literal, Span, TokenStream, TokenTree};
use syn::Lit;

use crate::rule::position::{Line, Offset};

const LICENSE_MARKERS: &[&str] = &["SPDX-License-Identifier", "Copyright"];
const SAFETY_MARKER: &str = "SAFETY:";
const OPEN_WORK_MARKERS: &[&str] = &["TODO", "FIXME"];
const SAFETY_REACH: usize = 2;
const LINE_OPENER: &str = "//";
const BLOCK_OPENER: &str = "/*";
const BLOCK_CLOSER: &str = "*/";

pub(crate) struct Comment {
	pub(crate) line: Line,
	pub(crate) last_line: Line,
	pub(crate) text: String,
	pub(crate) next_line: Option<Line>,
	pub(crate) leading: bool,
	pub(crate) trailing: bool,
	pub(crate) joins_previous: bool,
}

pub(crate) struct Run {
	pub(crate) line: Line,
	pub(crate) last_line: Line,
}

pub(crate) struct Text {
	pub(crate) line: Line,
	pub(crate) text: String,
}

pub(crate) struct Scan {
	pub(crate) comments: Vec<Comment>,
	pub(crate) strings: Vec<Text>,
	pub(crate) unsafe_lines: Vec<Line>,
}

struct Lines<'text> {
	text: &'text str,
	starts: Vec<Offset>,
}

struct Leaves<'text> {
	lines: &'text Lines<'text>,
	tokens: Vec<Token>,
	strings: Vec<Text>,
	unsafe_lines: Vec<Line>,
}

struct Token {
	start: Offset,
	end: Offset,
	line: Line,
	last_line: Line,
}

struct Gap {
	start: Offset,
	end: Offset,
	previous_line: Option<Line>,
	next_line: Option<Line>,
}

struct Piece {
	start: Offset,
	end: Offset,
}

struct Pieces<'lines, 'text> {
	lines: &'lines Lines<'text>,
	cursor: Offset,
	end: Offset,
}

struct Cursor<'text> {
	text: &'text str,
	offset: Offset,
}

pub(crate) fn scan(text: &str) -> Result<Scan, LexError> {
	let stream: TokenStream = text.parse()?;
	let lines = Lines::new(text);
	let mut leaves = Leaves::new(&lines);
	leaves.collect(stream);
	let length = text.len();
	let end = Offset::new(length);
	let gaps = scan_gaps(&leaves.tokens, end);
	let mut comments = Vec::new();
	for gap in &gaps {
		lines.extend_comments(gap, &mut comments);
	}
	let scan = Scan {
		comments,
		strings: leaves.strings,
		unsafe_lines: leaves.unsafe_lines,
	};
	Ok(scan)
}

fn scan_gaps(tokens: &[Token], end: Offset) -> Vec<Gap> {
	let mut gaps = Vec::new();
	let mut cursor = Offset::START;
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

trait BlockComment {
	fn block_length(&self) -> usize;
}

impl BlockComment for str {
	fn block_length(&self) -> usize {
		let mut depth: usize = 0;
		let mut cursor = Cursor {
			text: self,
			offset: Offset::START,
		};
		while cursor.is_inside() {
			let rest = cursor.rest();
			if rest.starts_with(BLOCK_OPENER) {
				depth += 1;
				cursor.advance(BLOCK_OPENER.len());
				continue;
			}
			if cursor.is_plain_text() {
				cursor.advance(rest.chars().next().map_or(1, char::len_utf8));
				continue;
			}
			depth -= 1;
			cursor.advance(BLOCK_CLOSER.len());
			let is_closed = depth == 0;
			if is_closed {
				return cursor.offset.bytes();
			}
		}
		self.len()
	}
}

impl<'text> Cursor<'text> {
	fn is_inside(&self) -> bool {
		self.offset.bytes() < self.text.len()
	}

	fn is_plain_text(&self) -> bool {
		!self.rest().starts_with(BLOCK_CLOSER)
	}

	fn rest(&self) -> &'text str {
		&self.text[self.offset.bytes()..]
	}

	fn advance(&mut self, length: usize) {
		self.offset = self.offset.advance(length);
	}
}

impl Comment {
	fn is_joined_by(&self, gap: &Gap, line: Line) -> bool {
		let trailing = gap.previous_line == Some(line);
		!trailing && !self.trailing && self.last_line.is_followed_by(line)
	}

	fn is_standalone(&self) -> bool {
		!self.trailing
	}

	fn is_unmarked(&self) -> bool {
		let body = self.text.trim_start_matches('/').trim_start();
		!body.starts_with(SAFETY_MARKER)
	}

	fn is_open_work(&self) -> bool {
		let body = self.text.trim_start_matches(['/', '*']).trim_start();
		OPEN_WORK_MARKERS.iter().any(|marker| body.starts_with(marker))
	}

	fn join(&mut self, last_line: Line, text: &str) {
		self.last_line = last_line;
		self.text.push('\n');
		self.text.push_str(text);
	}
}

trait Comments {
	fn find_open(&mut self, gap: &Gap, line: Line) -> Option<&mut Comment>;
	fn push_new(&mut self, gap: &Gap, run: Run, text: &str);
}

impl Comments for Vec<Comment> {
	fn find_open(&mut self, gap: &Gap, line: Line) -> Option<&mut Comment> {
		self.last_mut().filter(|open| open.is_joined_by(gap, line))
	}

	fn push_new(&mut self, gap: &Gap, run: Run, text: &str) {
		let trailing = gap.is_trailing(run.line);
		let leading = gap.previous_line.is_none();
		let joins_previous = gap.is_joining(run.line, self);
		let owned = text.to_string();
		let comment = Comment {
			line: run.line,
			last_line: run.last_line,
			text: owned,
			next_line: gap.next_line,
			leading,
			trailing,
			joins_previous,
		};
		self.push(comment);
	}
}

trait Keyword {
	fn is_unsafe(&self) -> bool;
}

impl Keyword for Ident {
	fn is_unsafe(&self) -> bool {
		self == "unsafe"
	}
}

impl Piece {
	fn last_byte(&self) -> Offset {
		Offset::new(self.end.bytes() - 1)
	}
}

impl Iterator for Pieces<'_, '_> {
	type Item = Piece;

	fn next(&mut self) -> Option<Piece> {
		let piece = self.lines.piece(self.cursor, self.end)?;
		self.cursor = piece.end;
		Some(piece)
	}
}

impl Gap {
	fn is_trailing(&self, line: Line) -> bool {
		self.previous_line == Some(line)
	}

	fn is_joining(&self, line: Line, comments: &[Comment]) -> bool {
		!self.is_trailing(line) && comments.last().is_some_and(Comment::is_standalone)
	}
}

impl Run {
	pub(crate) fn is_multiline(&self) -> bool {
		self.last_line > self.line
	}
}

impl Token {
	fn starts_after(&self, cursor: Offset) -> bool {
		self.start > cursor
	}

	fn ends_by(&self, cursor: Offset) -> bool {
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
		self.is_license(comment) || self.is_safety(comment) || comment.is_open_work()
	}

	fn is_safety(&self, comment: &Comment) -> bool {
		if comment.is_unmarked() {
			return false;
		}
		let last = comment.next_line.unwrap_or(comment.last_line).advance(SAFETY_REACH);
		self.unsafe_lines.iter().any(|line| (comment.line..=last).contains(line))
	}
}

impl<'text> Lines<'text> {
	fn new(text: &'text str) -> Lines<'text> {
		let mut starts = vec![Offset::START];
		starts.extend(text.match_indices('\n').map(|(index, _)| Offset::new(index + 1)));
		Lines {
			text,
			starts,
		}
	}

	fn offset(&self, at: LineColumn) -> Offset {
		let start = self.starts[at.line - 1];
		match self.text[start.bytes()..].char_indices().nth(at.column) {
			Some((index, _)) => start.advance(index),
			None => Offset::new(self.text.len()),
		}
	}

	fn line_of(&self, offset: Offset) -> Line {
		Line::new(self.starts.partition_point(|start| start.is_at_or_before(offset)))
	}

	fn extend_comments(&self, gap: &Gap, comments: &mut Vec<Comment>) {
		let found = self.comments(gap);
		comments.extend(found);
	}

	fn comments(&self, gap: &Gap) -> Vec<Comment> {
		let pieces = Pieces {
			lines: self,
			cursor: gap.start,
			end: gap.end,
		};
		let mut comments = Vec::new();
		for piece in pieces {
			self.add_comment(gap, &piece, &mut comments);
		}
		comments
	}

	fn add_comment(&self, gap: &Gap, piece: &Piece, comments: &mut Vec<Comment>) {
		let line = self.line_of(piece.start);
		let last = piece.last_byte();
		let last_line = self.line_of(last);
		let run = Run {
			line,
			last_line,
		};
		let text = self.text_of(piece);
		let open = comments.find_open(gap, line);
		match open {
			Some(open) => open.join(last_line, text),
			None => comments.push_new(gap, run, text),
		}
	}

	fn text_of(&self, piece: &Piece) -> &'text str {
		&self.text[piece.start.bytes()..piece.end.bytes()]
	}

	fn piece(&self, start: Offset, end: Offset) -> Option<Piece> {
		let gap = &self.text[start.bytes()..end.bytes()];
		let block = gap.find(BLOCK_OPENER);
		let opener = gap.find(LINE_OPENER).into_iter().chain(block).min()?;
		let rest = &gap[opener..];
		let length = match block == Some(opener) {
			true => rest.block_length(),
			false => rest.find('\n').unwrap_or(rest.len()),
		};
		Some(Piece {
			start: start.advance(opener),
			end: start.advance(opener + length),
		})
	}
}

impl<'text> Leaves<'text> {
	fn new(lines: &'text Lines<'text>) -> Leaves<'text> {
		Leaves {
			lines,
			tokens: Vec::new(),
			strings: Vec::new(),
			unsafe_lines: Vec::new(),
		}
	}

	fn collect(&mut self, stream: TokenStream) {
		for tree in stream {
			self.collect_tree(tree);
		}
	}

	fn collect_tree(&mut self, tree: TokenTree) {
		match tree {
			TokenTree::Group(group) => self.collect_group(&group),
			TokenTree::Ident(ident) => self.push_ident(&ident),
			TokenTree::Literal(literal) => self.push_literal(&literal),
			other => self.push_tree(&other),
		}
	}

	fn collect_group(&mut self, group: &Group) {
		let open = group.span_open();
		self.push(open);
		let stream = group.stream();
		self.collect(stream);
		let close = group.span_close();
		self.push(close);
	}

	fn push_ident(&mut self, ident: &Ident) {
		let span = ident.span();
		if ident.is_unsafe() {
			self.mark_unsafe(span);
		}
		self.push(span);
	}

	fn mark_unsafe(&mut self, span: Span) {
		self.unsafe_lines.push(Line::from(span.start()));
	}

	fn push_literal(&mut self, literal: &Literal) {
		self.push_string(literal);
		let span = literal.span();
		self.push(span);
	}

	fn push_tree(&mut self, tree: &TokenTree) {
		let span = tree.span();
		self.push(span);
	}

	fn push_string(&mut self, literal: &Literal) {
		let text = match Lit::new(literal.clone()) {
			Lit::Str(string) => string.value(),
			Lit::ByteStr(string) => String::from_utf8_lossy(&string.value()).into_owned(),
			_ => return,
		};
		self.strings.push(Text {
			line: Line::from(literal.span().start()),
			text,
		});
	}

	fn push(&mut self, span: Span) {
		self.tokens.push(Token {
			start: self.lines.offset(span.start()),
			end: self.lines.offset(span.end()),
			line: Line::from(span.start()),
			last_line: Line::from(span.end()),
		});
	}
}

#[cfg(test)]
mod tests;
