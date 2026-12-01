// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::key::encoded::{EncodedKey, EncodedKeyRange};
use tag::KeyTag;

pub mod any;
pub mod bound;
pub mod catalog;
pub mod column;
pub mod config;
#[cfg(test)]
mod cross_kind_order;
pub mod flow;
pub mod identity;
pub mod metric;
pub mod namespace;
pub mod operator;
pub mod output_watermark;
pub mod partition;
pub mod procedure;
pub mod queue;
pub mod ringbuffer;
pub mod row;
pub mod series;
pub mod sort_run;
pub mod system;
pub mod tag;
pub mod typed;

pub trait KeyRangeCodec {
	const TAG: KeyTag;

	fn start(&self) -> Option<EncodedKey>;

	fn end(&self) -> Option<EncodedKey>;

	fn decode(range: &EncodedKeyRange) -> (Option<Self>, Option<Self>)
	where
		Self: Sized;
}

#[cfg(test)]
pub mod tests;
