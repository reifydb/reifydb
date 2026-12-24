// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_model::common::WindowKind;

use crate::operator::state::seal::coord::Coord;

pub struct WindowSettings<C: Coord> {
	pub kind: WindowKind,
	pub size: Option<C::Span>,
	pub pane: Option<C::Span>,
	pub lag: Option<C::Span>,
	pub slide: Option<C::Span>,
	pub gap: Option<C::Span>,
	pub drop: C::Span,
	pub immutable: Option<C::Span>,
}

impl<C: Coord> WindowSettings<C> {
	pub fn fixed_size(&self) -> C::Span {
		self.size.expect("a tumbling, sliding or rolling window must carry a size")
	}
}

#[cfg(test)]
mod tests;
