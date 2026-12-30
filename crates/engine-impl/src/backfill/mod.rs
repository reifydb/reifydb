// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	collections::{BTreeMap, BTreeSet},
	mem::replace,
	num::NonZeroU64,
	ops::ControlFlow,
	sync::Arc,
};

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout, border_layout, names::NameLookup},
	shape::RowFamily,
	view::{Row, RowSlot},
};
use reifydb_engine_api::backfill::{BackfillScan, ScanOrder};
#[cfg(feature = "testing")]
use reifydb_flow::backfill::testing::{InstalledScanHooks, TestingScan};
use reifydb_flow::{
	backfill::{Scan, ScanSources, backfill_partitioned},
	operator::source::series_layout,
};
use reifydb_model::{
	common::CommitVersion,
	interface::{
		catalog::{
			column::{columns_layout, view_layout},
			object::ObjectId,
			view::ViewStorageKind,
		},
		change::Change,
		resolved::buffer::ResolvedSeries,
	},
	internal_err,
};
use reifydb_routine_abi::value_call::storage_value;
use reifydb_rql_evaluate::stack::SymbolTable;
use reifydb_transaction_api::transaction::Transaction;
use reifydb_value::{
	error::ValueError,
	fragment::Fragment,
	params::Params,
	value::{Value, partition::ScanPartitions, system_columns::SystemColumn},
};
use smallvec::SmallVec;

use crate::vm::{
	services::Services,
	volcano::{
		query::{Next, QueryContext, QueryNode, query_budget},
		scan::{
			ringbuffer::RingBufferScan, series::SeriesScanNode, series_tiered::TieredSeriesScanNode,
			table::TableScanNode, view::ViewScanNode,
		},
	},
};

pub fn run<'a>(
	services: &Arc<Services>,
	tx: Transaction<'a>,
	sources: &BTreeSet<ObjectId>,
	batch_size: NonZeroU64,
	mut consume: impl FnMut(&mut TransactionScan<'a>, Change, &RowLayout) -> Result<(), ValueError>,
) -> Result<(), ValueError> {
	let sources = whole_sources(sources);
	run_partitioned(services, tx, &sources, batch_size, ScanOrder::OldestFirst, |scan, change, layout| {
		consume(scan, change, layout).map(ControlFlow::Continue)
	})
}

fn whole_sources(sources: &BTreeSet<ObjectId>) -> BTreeMap<ObjectId, ScanPartitions> {
	sources.iter().map(|&source| (source, ScanPartitions::All)).collect()
}

pub fn run_partitioned<'a>(
	services: &Arc<Services>,
	tx: Transaction<'a>,
	sources: &BTreeMap<ObjectId, ScanPartitions>,
	batch_size: NonZeroU64,
	order: ScanOrder,
	mut consume: impl FnMut(&mut TransactionScan<'a>, Change, &RowLayout) -> Result<ControlFlow<()>, ValueError>,
) -> Result<(), ValueError> {
	let mut scan = TransactionScan {
		services: Arc::clone(services),
		tx,
		opened: None,
		order,
	};
	#[cfg(feature = "testing")]
	if let Some(InstalledScanHooks(hooks)) = services.ioc.try_resolve::<InstalledScanHooks>() {
		return backfill_partitioned(
			&mut TestingScan::over(scan, hooks),
			sources,
			batch_size,
			|testing, change, layout| consume(testing.scan_mut(), change, layout),
		);
	}
	backfill_partitioned(&mut scan, sources, batch_size, &mut consume)
}

pub struct BackfillCursor {
	services: Arc<Services>,
	sources: ScanSources,
	parked: Parked,
}

enum Parked {
	Plain(Option<Opened>),
	#[cfg(feature = "testing")]
	Testing(TestingScan<Option<Opened>>),
}

impl BackfillCursor {
	pub fn new(services: &Arc<Services>, sources: &[ObjectId]) -> Self {
		let parked = Parked::Plain(None);
		#[cfg(feature = "testing")]
		let parked = match services.ioc.try_resolve::<InstalledScanHooks>() {
			Some(InstalledScanHooks(hooks)) => Parked::Testing(TestingScan::over(None, hooks)),
			None => parked,
		};
		Self {
			services: Arc::clone(services),
			sources: ScanSources::new(sources.iter().map(|&source| (source, ScanPartitions::All))),
			parked,
		}
	}

	pub fn next(
		&mut self,
		tx: Transaction<'_>,
		batch_size: NonZeroU64,
	) -> Result<Option<(Vec<Change>, RowLayout)>, ValueError> {
		let services = Arc::clone(&self.services);
		match replace(&mut self.parked, Parked::Plain(None)) {
			Parked::Plain(opened) => {
				let mut scan = TransactionScan {
					services,
					tx,
					opened,
					order: ScanOrder::OldestFirst,
				};
				let next = self.sources.next_change(&mut scan, batch_size);
				self.parked = Parked::Plain(scan.opened);
				next
			}
			#[cfg(feature = "testing")]
			Parked::Testing(testing) => {
				let mut scan = testing.map(|opened| TransactionScan {
					services,
					tx,
					opened,
					order: ScanOrder::OldestFirst,
				});
				let next = self.sources.next_change(&mut scan, batch_size);
				self.parked = Parked::Testing(scan.map(|scan| scan.opened));
				next
			}
		}
	}
}

impl BackfillScan for BackfillCursor {
	fn next(
		&mut self,
		tx: Transaction<'_>,
		batch_size: NonZeroU64,
	) -> Result<Option<(Vec<Change>, RowLayout)>, ValueError> {
		BackfillCursor::next(self, tx, batch_size)
	}
}

pub struct TransactionScan<'a> {
	services: Arc<Services>,
	tx: Transaction<'a>,
	opened: Option<Opened>,
	order: ScanOrder,
}

struct Opened {
	node: Box<dyn QueryNode>,
	context: QueryContext,
	tagged_series: bool,
	source: RowLayout,
	layout: RowLayout,
}

type SourceNode = (Box<dyn QueryNode>, bool, RowLayout);

impl<'a> TransactionScan<'a> {
	pub fn transaction(&mut self) -> &mut Transaction<'a> {
		&mut self.tx
	}

	fn query_context(&self, batch_size: NonZeroU64) -> Arc<QueryContext> {
		Arc::new(QueryContext {
			services: Arc::clone(&self.services),
			source: None,
			batch_size: batch_size.get(),
			params: Params::None,
			symbols: SymbolTable::new(),
			identity: self.tx.identity(),
			memory: query_budget(&self.services),
			statement: self.tx.context().statement,
			io: None,
			returning: None,
		})
	}

	fn node(
		&mut self,
		source: ObjectId,
		partitions: ScanPartitions,
		context: &Arc<QueryContext>,
	) -> Result<SourceNode, ValueError> {
		let catalog = &self.services.catalog;
		let tx = &mut self.tx;
		let order = self.order;
		match source {
			ObjectId::Table(id) => {
				let table = catalog.resolve_table(tx, id)?;
				let layout = columns_layout(table.columns(), RowFamily::Table)?;
				let node = match partitions {
					ScanPartitions::All => {
						TableScanNode::new(table, None, Arc::clone(context), tx)?
					}
					ScanPartitions::One(partition) => {
						TableScanNode::new(table, Some(partition), Arc::clone(context), tx)?
					}
					ScanPartitions::Many(listed) => {
						TableScanNode::with_partitions(table, listed, Arc::clone(context), tx)?
					}
					ScanPartitions::Nothing => {
						TableScanNode::new(table, None, Arc::clone(context), tx)?.exhausted()
					}
				}
				.keep_dictionary_ids();
				let node = match order {
					ScanOrder::OldestFirst => node.oldest_first(),
					ScanOrder::NewestFirst => node,
				};
				Ok((Box::new(node), false, layout))
			}
			ObjectId::View(id) => {
				let view = catalog.resolve_view(tx, id)?;
				let layout = view_layout(view.def())?;
				let nothing = partitions == ScanPartitions::Nothing;
				let partition = match partitions {
					ScanPartitions::One(partition) => Some(partition),
					ScanPartitions::All | ScanPartitions::Many(_) | ScanPartitions::Nothing => None,
				};
				if view.def().storage_kind() == ViewStorageKind::RingBuffer {
					let node = RingBufferScan::for_view(view, partition, Arc::clone(context), tx)?
						.keep_dictionary_ids();
					let node = match order {
						ScanOrder::OldestFirst => node.oldest_first(),
						ScanOrder::NewestFirst => node,
					};
					let node = if nothing {
						node.exhausted()
					} else {
						node
					};
					return Ok((Box::new(node), false, layout));
				}
				let node = ViewScanNode::new(view, partition, Arc::clone(context), tx)?
					.keep_dictionary_ids();
				let node = match order {
					ScanOrder::OldestFirst => node.oldest_first(),
					ScanOrder::NewestFirst => node,
				};
				let node = if nothing {
					node.exhausted()
				} else {
					node
				};
				Ok((Box::new(node), false, layout))
			}
			ObjectId::RingBuffer(id) => {
				let ringbuffer = catalog.resolve_ringbuffer(tx, id)?;
				let layout = columns_layout(ringbuffer.columns(), RowFamily::RingBuffer)?;
				let node = RingBufferScan::new(ringbuffer, None, Arc::clone(context), tx)?
					.keep_dictionary_ids();
				let node = match order {
					ScanOrder::OldestFirst => node.oldest_first(),
					ScanOrder::NewestFirst => node,
				};
				Ok((Box::new(node), false, layout))
			}
			ObjectId::Series(id) => {
				let series = catalog.get_series(tx, id)?;
				let layout = series_layout(&series)?;
				let namespace = catalog.resolve_namespace(tx, series.namespace)?;
				let tagged = series.tag.is_some();
				let series =
					ResolvedSeries::new(Fragment::internal(series.name.clone()), namespace, series);
				let node = SeriesScanNode::new(series, None, None, None, None, Arc::clone(context))?
					.keep_dictionary_ids();
				let node = match order {
					ScanOrder::OldestFirst => node.oldest_first(),
					ScanOrder::NewestFirst => node,
				};
				Ok((Box::new(TieredSeriesScanNode::new(node)), tagged, layout))
			}
			ObjectId::TableVirtual(_) | ObjectId::Dictionary(_) | ObjectId::Queue(_) => {
				internal_err!("backfill cannot scan source {:?}: it has no row scan node", source)
			}
		}
	}

	fn open_node(&mut self, source_node: SourceNode, context: &QueryContext) -> Result<(), ValueError> {
		let (node, tagged_series, layout) = source_node;
		self.opened = Some(Opened {
			node,
			context: context.clone(),
			tagged_series,
			layout: border_layout(&layout)?,
			source: layout,
		});
		Ok(())
	}
}

impl Scan for TransactionScan<'_> {
	fn version(&self) -> CommitVersion {
		self.tx.version()
	}

	fn open(&mut self, source: ObjectId, batch_size: NonZeroU64) -> Result<(), ValueError> {
		self.open_partition(source, ScanPartitions::All, batch_size)
	}

	fn open_partition(
		&mut self,
		source: ObjectId,
		partitions: ScanPartitions,
		batch_size: NonZeroU64,
	) -> Result<(), ValueError> {
		let context = self.query_context(batch_size);
		let source_node = self.node(source, partitions, &context)?;
		self.open_node(source_node, &context)
	}

	fn next(&mut self) -> Result<Option<(RowLayout, Vec<Row>)>, ValueError> {
		let Some(opened) = self.opened.as_mut() else {
			return internal_err!("transaction scan pulled before any source was opened");
		};
		let mut scanned = Vec::new();
		while (scanned.len() as u64) < opened.context.batch_size.max(1) {
			match opened.node.next(&mut self.tx, &mut opened.context)? {
				Next::Row(row) => scanned.push(row),
				Next::Done => break,
				Next::Pending(wait) => {
					panic!("volcano returned pending {wait:?} without an async shell")
				}
			}
		}
		if scanned.is_empty() {
			return Ok(None);
		}
		let scanned_layout = opened.node.layout();
		let user: Vec<&LayoutColumn> = scanned_layout
			.user_columns()
			.enumerate()
			.filter(|(index, _)| !(opened.tagged_series && *index == 1))
			.map(|(_, column)| column)
			.chain(scanned_layout
				.columns()
				.iter()
				.filter(|column| SystemColumn::from_name(&column.name).is_some()))
			.collect();
		let names = NameLookup::new(user.iter().map(|column| column.name.as_str()));
		let sources: Vec<Option<RowSlot>> = opened
			.source
			.columns()
			.iter()
			.map(|column| names.first(&column.name).map(|index| user[index].slot))
			.collect();
		let rows = scanned
			.iter()
			.map(|row| {
				Row::new(
					SmallVec::new(),
					sources.iter()
						.zip(opened.source.columns())
						.map(|(source, column)| {
							match source.map(|slot| storage_value(row.value(slot))) {
								Some(Value::None {
									..
								})
								| None => Value::none_of(
									column.field_type.value_type.clone(),
								),
								Some(value) => value,
							}
						})
						.collect(),
				)
			})
			.collect();
		Ok(Some((opened.layout.clone(), rows)))
	}
}

#[cfg(test)]
mod tests;
