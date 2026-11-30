// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_core::key::typed::OpaqueKey;

#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub enum Cursor<S, K> {
	#[default]
	NotStarted,
	InProgress {
		last_key: K,
	},
	Exhausted {
		last_key: Option<K>,
		stop: Option<S>,
	},
}

pub type RangeCursor = Cursor<(), OpaqueKey>;

pub trait ScannedStop {
	fn scanned(&self) -> bool;
}

impl<S: ScannedStop, K> Cursor<S, K> {
	pub fn scanned_to_end(&self) -> bool {
		matches!(self, Cursor::Exhausted { stop: Some(s), .. } if s.scanned())
	}
}

impl<S, K: Clone> Cursor<S, K> {
	pub fn new() -> Self {
		Self::default()
	}

	pub fn start_exhausted() -> Self {
		Cursor::Exhausted {
			last_key: None,
			stop: None,
		}
	}

	pub fn is_exhausted(&self) -> bool {
		matches!(self, Cursor::Exhausted { .. })
	}

	pub fn last_key(&self) -> Option<&K> {
		match self {
			Cursor::NotStarted => None,
			Cursor::InProgress {
				last_key,
			} => Some(last_key),
			Cursor::Exhausted {
				last_key,
				..
			} => last_key.as_ref(),
		}
	}

	pub fn stop(&self) -> Option<&S> {
		match self {
			Cursor::Exhausted {
				stop,
				..
			} => stop.as_ref(),
			_ => None,
		}
	}

	pub fn advance(&mut self, key: K) {
		*self = match self {
			Cursor::Exhausted {
				stop,
				..
			} => Cursor::Exhausted {
				last_key: Some(key),
				stop: stop.take(),
			},
			_ => Cursor::InProgress {
				last_key: key,
			},
		};
	}

	pub fn resume(&mut self, key: K) {
		*self = Cursor::InProgress {
			last_key: key,
		};
	}

	pub fn finish(&mut self) {
		let last_key = self.last_key().cloned();
		*self = Cursor::Exhausted {
			last_key,
			stop: None,
		};
	}

	pub fn finish_with(&mut self, stop: S) {
		let last_key = self.last_key().cloned();
		*self = Cursor::Exhausted {
			last_key,
			stop: Some(stop),
		};
	}

	pub fn reopen(&mut self) {
		*self = match self.last_key() {
			Some(k) => Cursor::InProgress {
				last_key: k.clone(),
			},
			None => Cursor::NotStarted,
		};
	}

	pub fn reset(&mut self) {
		*self = Cursor::NotStarted;
	}
}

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
