// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ServedChunk<B> {
	Served(B),
	Gap,
}

impl<B> ServedChunk<B> {
	pub fn is_gap(&self) -> bool {
		matches!(self, ServedChunk::Gap)
	}

	pub fn served(self) -> Option<B> {
		match self {
			ServedChunk::Served(batch) => Some(batch),
			ServedChunk::Gap => None,
		}
	}
}

#[cfg(test)]
mod tests;
