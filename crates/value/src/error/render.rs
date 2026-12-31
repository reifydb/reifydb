// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::fmt::Write;

use super::Diagnostic;
use crate::fragment::Fragment;

const GRAPHQL_CODES: &str = "GRAPHQL_";

pub trait DiagnosticRenderer {
	fn render(&self, diagnostic: &Diagnostic) -> String;
}

pub struct DefaultRenderer;

fn is_graphql(diagnostic: &Diagnostic) -> bool {
	diagnostic.code.starts_with(GRAPHQL_CODES)
}

fn own_text(fragment: &Fragment) -> &str {
	match fragment {
		Fragment::Statement {
			source,
			..
		} => source,
		Fragment::Derived {
			origin,
			..
		} => &origin.source,
		Fragment::Internal {
			..
		}
		| Fragment::None => "",
	}
}

pub fn get_line(source: &str, line: u32) -> &str {
	source.lines().nth((line - 1) as usize).unwrap_or("")
}

fn fragment_start(line_content: &str, fragment: &str, column: u32) -> usize {
	let column_start = (column as usize).saturating_sub(1);
	let at_column = line_content.char_indices().nth(column_start).map(|(byte, _)| &line_content[byte..]);
	if !fragment.is_empty() && at_column.is_some_and(|rest| rest.starts_with(fragment)) {
		return column_start;
	}
	match line_content.find(fragment) {
		Some(byte) => line_content[..byte].chars().count(),
		None => column_start,
	}
}

impl DiagnosticRenderer for DefaultRenderer {
	fn render(&self, diagnostic: &Diagnostic) -> String {
		let mut output = String::new();

		if diagnostic.cause.is_none() {
			self.render_flat(&mut output, diagnostic);
		} else {
			self.render_nested(&mut output, diagnostic, 0, is_graphql(diagnostic));
		}

		output
	}
}

impl DefaultRenderer {
	fn render_flat(&self, output: &mut String, diagnostic: &Diagnostic) {
		self.render_flat_header(output, diagnostic);
		self.render_flat_location(output, diagnostic);
		self.render_flat_operator_chain(output, diagnostic);
		self.render_flat_trailing(output, diagnostic);
	}

	#[inline]
	fn render_flat_header(&self, output: &mut String, diagnostic: &Diagnostic) {
		let _ = writeln!(output, "Error {}", diagnostic.code);
		let _ = writeln!(output, "  {}", diagnostic.message);
		let _ = writeln!(output);
	}

	#[inline]
	fn render_flat_location(&self, output: &mut String, diagnostic: &Diagnostic) {
		if let Some(located) = diagnostic.fragment() {
			let fragment = located.text();
			let line = located.line().0;
			let col = located.column().0;
			let (heading, text) = match is_graphql(diagnostic) {
				true => ("GRAPHQL", own_text(&located)),
				false => ("RQL", diagnostic.rql.as_deref().unwrap_or("")),
			};

			let _ = writeln!(output, "LOCATION");
			let _ = writeln!(output, "  line {}, column {}", line, col);
			let _ = writeln!(output);

			let line_content = get_line(text, line);

			let _ = writeln!(output, "{heading}");
			let _ = writeln!(output, "  {} │ {}", line, line_content);
			let fragment_start = fragment_start(line_content, fragment, col);
			let _ = writeln!(output, "    │ {}{}", " ".repeat(fragment_start), "~".repeat(fragment.len()));
			let _ = writeln!(output, "    │");

			let label_text = diagnostic.label.as_deref().unwrap_or("");
			if !label_text.is_empty() {
				let fragment_center = fragment_start + fragment.len() / 2;
				let label_center_offset = if label_text.len() / 2 > fragment_center {
					0
				} else {
					fragment_center - label_text.len() / 2
				};

				let _ = writeln!(output, "    │ {}{}", " ".repeat(label_center_offset), label_text);
			}
			let _ = writeln!(output);
		}
	}

	#[inline]
	fn render_flat_operator_chain(&self, output: &mut String, diagnostic: &Diagnostic) {
		if let Some(chain) = &diagnostic.operator_chain
			&& !chain.is_empty()
		{
			let _ = writeln!(output, "OPERATOR CHAIN");
			for (i, entry) in chain.iter().enumerate() {
				let _ = writeln!(
					output,
					"  {}. {} (node_id={}, version={})",
					i + 1,
					entry.operator_name,
					entry.node_id,
					entry.operator_version
				);
			}
			let _ = writeln!(output);
		}
	}

	#[inline]
	fn render_flat_trailing(&self, output: &mut String, diagnostic: &Diagnostic) {
		if let Some(help) = &diagnostic.help {
			let _ = writeln!(output, "HELP");
			let _ = writeln!(output, "  {}", help);
			let _ = writeln!(output);
		}

		if let Some(col) = &diagnostic.column {
			let _ = writeln!(output, "COLUMN");
			let _ = writeln!(output, "  column `{}` is of type `{}`", col.name, col.r#type);
			let _ = writeln!(output);
		}

		if !diagnostic.notes.is_empty() {
			let _ = writeln!(output, "NOTES");
			for note in &diagnostic.notes {
				let _ = writeln!(output, "  • {}", note);
			}
		}
	}

	fn render_nested(&self, output: &mut String, diagnostic: &Diagnostic, depth: usize, in_graphql: bool) {
		let indent = if depth == 0 {
			""
		} else {
			"  "
		};
		let prefix = if depth == 0 {
			""
		} else {
			"↳ "
		};

		self.render_nested_header(output, diagnostic, indent, prefix);
		self.render_nested_location(output, diagnostic, indent, in_graphql);

		if let Some(cause) = &diagnostic.cause {
			self.render_nested(output, cause, depth + 1, in_graphql || is_graphql(cause));
		}

		self.render_nested_trailing(output, diagnostic, indent, depth);
	}

	#[inline]
	fn render_nested_header(&self, output: &mut String, diagnostic: &Diagnostic, indent: &str, prefix: &str) {
		let _ = writeln!(output, "{}{} Error {}: {}", indent, prefix, diagnostic.code, diagnostic.message);
	}

	#[inline]
	fn render_nested_location(&self, output: &mut String, diagnostic: &Diagnostic, indent: &str, in_graphql: bool) {
		if let Some(located) = diagnostic.fragment() {
			let fragment = located.text();
			let line = located.line().0;
			let col = located.column().0;
			let text = match in_graphql {
				true => own_text(&located),
				false => diagnostic.rql.as_deref().unwrap_or(""),
			};

			let _ = writeln!(
				output,
				"{}  at {} (line {}, column {})",
				indent,
				if text.is_empty() {
					"unknown".to_string()
				} else {
					format!("\"{}\"", fragment)
				},
				line,
				col
			);
			let _ = writeln!(output);

			let line_content = get_line(text, line);

			let _ = writeln!(output, "{}  {} │ {}", indent, line, line_content);
			let fragment_start = fragment_start(line_content, fragment, col);
			let _ = writeln!(
				output,
				"{}    │ {}{}",
				indent,
				" ".repeat(fragment_start),
				"~".repeat(fragment.len())
			);

			let label_text = diagnostic.label.as_deref().unwrap_or("");
			if !label_text.is_empty() {
				let fragment_center = fragment_start + fragment.len() / 2;
				let label_center_offset = if label_text.len() / 2 > fragment_center {
					0
				} else {
					fragment_center - label_text.len() / 2
				};

				let _ = writeln!(
					output,
					"{}    │ {}{}",
					indent,
					" ".repeat(label_center_offset),
					label_text
				);
			}
			let _ = writeln!(output);
		}
	}

	#[inline]
	fn render_nested_trailing(&self, output: &mut String, diagnostic: &Diagnostic, indent: &str, depth: usize) {
		if let Some(help) = &diagnostic.help {
			let _ = writeln!(output, "{}  help: {}", indent, help);
		}

		if let Some(col) = &diagnostic.column {
			let _ = writeln!(output, "{}  column `{}` is of type `{}`", indent, col.name, col.r#type);
		}

		if !diagnostic.notes.is_empty() {
			for note in &diagnostic.notes {
				let _ = writeln!(output, "{}  note: {}", indent, note);
			}
		}

		if depth > 0 {
			let _ = writeln!(output);
		}
	}
}

impl DefaultRenderer {
	pub fn render_string(diagnostic: &Diagnostic) -> String {
		DefaultRenderer.render(diagnostic)
	}
}
