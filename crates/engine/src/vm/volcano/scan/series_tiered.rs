// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_assertions)]
use reifydb_codec::key::encoded::EncodedKey;
use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_transaction::transaction::Transaction;
use reifydb_value::{error::ValueError, reifydb_assertions};
use tracing::instrument;

use super::series::SeriesScanNode;
use crate::vm::volcano::query::{QueryContext, QueryNode};

pub struct TieredSeriesScanNode {
	rows: SeriesScanNode,
	#[cfg(reifydb_assertions)]
	last: Option<EncodedKey>,
}

impl TieredSeriesScanNode {
	pub fn new(rows: SeriesScanNode) -> Self {
		Self {
			rows,
			#[cfg(reifydb_assertions)]
			last: None,
		}
	}
}

impl QueryNode for TieredSeriesScanNode {
	fn layout(&self) -> &RowLayout {
		self.rows.layout()
	}

	#[instrument(name = "volcano::scan::series_tiered::next", level = "trace", skip_all)]
	fn next<'a>(&mut self, rx: &mut Transaction<'a>, _ctx: &mut QueryContext) -> Result<Option<Row>, ValueError> {
		let Some((key, row)) = self.rows.next_keyed(rx)? else {
			return Ok(None);
		};
		reifydb_assertions! {
			assert!(
				self.last.as_ref().is_none_or(|last| *last < key),
				"a series scan yielded a storage key that is not strictly after the previous one, so a row \
				 would come out twice or out of order across tiers (key={key:?}, previous={:?})",
				self.last
			);
			self.last = Some(key.clone());
		}
		let _ = key;
		Ok(Some(row))
	}
}
