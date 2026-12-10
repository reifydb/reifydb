// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub mod fixture;
pub mod from;
pub mod to;
pub mod types;
pub mod wire_type;

pub const NONE_MARKER: &str = "⟪none⟫";

const EXCERPT_CHARS: usize = 64;

pub fn excerpt(text: &str) -> String {
	match text.char_indices().nth(EXCERPT_CHARS) {
		Some((cut, _)) => format!("{}...", &text[..cut]),
		None => text.to_string(),
	}
}

pub fn none_marker() -> String {
	NONE_MARKER.to_string()
}
