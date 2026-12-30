// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{collections::BTreeMap, sync::Arc};

use reifydb_catalog_api::catalog::Catalog;
use reifydb_codec::row::{queue::EncodedQueueRow, shape::RowShape};
use reifydb_core::interface::store::{SingleVersionGet, SingleVersionRow};
use reifydb_engine_api::{
	engine::StandardEngine,
	queue::partition::{ordered_by_index, partition_by_indices, placement_of},
};
use reifydb_model::{
	interface::catalog::{id::buffer::QueueId, queue::Queue},
	internal_error,
	key::{any::TaggedKey, queue::QueueItemStateKey, row::RowKeyRange},
	partition::QueuePlacement,
};
use reifydb_runtime::context::transaction::TransactionContext;
use reifydb_transaction_api::{
	multi::RangeScope,
	queue::scheduling::{QueueAdmission, admit_ready_items},
	single::SingleTransaction,
	transaction::Transaction,
};
use reifydb_value::{
	error::ValueError,
	value::{identity::IdentityId, partition::Partition, row_number::RowNumber},
};
use tracing::{info, instrument};

const HYDRATE_BATCH: usize = 1024;

type QueuePage = Vec<(RowNumber, EncodedQueueRow)>;

struct Hydrator {
	context: Arc<TransactionContext>,
	catalog: Catalog,
	single: SingleTransaction,
}

struct QueueHydration<'a> {
	hydrator: &'a Hydrator,
	queue: &'a Queue,
	ordered_by: Option<usize>,
	partition_by: Vec<usize>,
	pending: BTreeMap<Partition, Vec<QueueAdmission>>,
	last_key: Option<TaggedKey>,
	has_next: bool,
	admitted: u64,
}

#[instrument(name = "queue::hydrate", level = "info", skip_all)]
pub fn hydrate_queues(engine: &StandardEngine) -> Result<u64, ValueError> {
	let hydrator = Hydrator::new(engine);

	let system = IdentityId::system();
	let mut query = engine.begin_query(system)?;
	let mut transaction = Transaction::Query(&mut query);

	let queues = hydrator.catalog.list_queues(&mut transaction)?;
	let admitted = hydrate_each(&hydrator, &mut transaction, &queues)?;

	info!(queues = queues.len(), items = admitted, "queue scheduling state hydrated");

	Ok(admitted)
}

fn hydrate_each(hydrator: &Hydrator, transaction: &mut Transaction<'_>, queues: &[Queue]) -> Result<u64, ValueError> {
	let mut admitted = 0u64;
	for queue in queues {
		admitted += hydrator.hydrate(transaction, queue)?;
	}
	Ok(admitted)
}

impl Hydrator {
	fn new(engine: &StandardEngine) -> Self {
		Self {
			catalog: engine.catalog(),
			single: engine.single().clone(),
			context: Arc::new(TransactionContext::system(engine.runtime_context().clone())),
		}
	}

	fn hydrate(&self, transaction: &mut Transaction<'_>, queue: &Queue) -> Result<u64, ValueError> {
		let mut hydration = QueueHydration::new(self, queue)?;
		while hydration.has_next {
			hydration.admit_page(transaction)?;
		}
		hydration.flush_pending()?;
		Ok(hydration.admitted)
	}

	fn flush(
		&self,
		queue: QueueId,
		partition: Partition,
		items: &mut Vec<QueueAdmission>,
	) -> Result<u64, ValueError> {
		let admitted = admit_ready_items(&self.context, &self.single, queue, partition, items)?;
		items.clear();
		Ok(admitted)
	}
}

impl<'a> QueueHydration<'a> {
	fn new(hydrator: &'a Hydrator, queue: &'a Queue) -> Result<Self, ValueError> {
		Ok(Self {
			hydrator,
			queue,
			ordered_by: ordered_by_index(queue)?,
			partition_by: partition_by_indices(queue),
			pending: BTreeMap::new(),
			last_key: None,
			has_next: true,
			admitted: 0,
		})
	}

	fn admit_page(&mut self, transaction: &mut Transaction<'_>) -> Result<(), ValueError> {
		let page = self.read_page(transaction)?;
		if page.is_empty() {
			return Ok(());
		}
		let shape = load_shape(&self.hydrator.catalog, transaction, self.queue, &page[0].1)?;
		let placements = self.place(&shape, &page)?;
		let states = self.read_states(&page, &placements)?;
		self.admit_unscheduled(&page, &placements, &states)
	}

	fn read_page(&mut self, transaction: &mut Transaction<'_>) -> Result<QueuePage, ValueError> {
		let mut page: QueuePage = Vec::with_capacity(HYDRATE_BATCH);
		let mut fetched = 0usize;
		let range = RowKeyRange::scan_range_rev(self.queue.id.into(), self.last_key.as_ref());
		let mut stream = transaction.range_rev(range, RangeScope::All, HYDRATE_BATCH)?;

		for _ in 0..HYDRATE_BATCH {
			let Some(item) = stream.next() else {
				break;
			};
			let item = item?;
			fetched += 1;
			if let TaggedKey::Row(key) = &item.key {
				page.push((key.row, EncodedQueueRow::from(item.bytes)));
			}
			self.last_key = Some(item.key.clone());
		}
		self.has_next = fetched >= HYDRATE_BATCH;
		Ok(page)
	}

	fn place(
		&self,
		shape: &RowShape,
		page: &[(RowNumber, EncodedQueueRow)],
	) -> Result<Vec<QueuePlacement>, ValueError> {
		page.iter()
			.map(|(_, encoded)| placement_of(shape, encoded, &self.partition_by, self.ordered_by))
			.collect()
	}

	fn read_states(
		&self,
		page: &[(RowNumber, EncodedQueueRow)],
		placements: &[QueuePlacement],
	) -> Result<Vec<Option<SingleVersionRow>>, ValueError> {
		let store = self.hydrator.single.read_store();
		let state_keys: Vec<_> = page
			.iter()
			.zip(placements)
			.map(|((row_number, _), placement)| {
				QueueItemStateKey::encoded(self.queue.id, placement.partition.clone(), *row_number)
			})
			.collect();
		SingleVersionGet::get(&store, &self.hydrator.context, &state_keys)
	}

	fn admit_unscheduled(
		&mut self,
		page: &[(RowNumber, EncodedQueueRow)],
		placements: &[QueuePlacement],
		states: &[Option<SingleVersionRow>],
	) -> Result<(), ValueError> {
		for (((row_number, encoded), placement), state) in page.iter().zip(placements).zip(states) {
			if state.is_some() {
				continue;
			}

			let items = self.pending.entry(placement.partition.clone()).or_default();
			items.push(QueueAdmission {
				row: *row_number,
				key_hash: placement.key_hash,
				not_before: encoded.not_before(),
			});

			let is_full = items.len() >= HYDRATE_BATCH;
			if is_full {
				self.admitted +=
					self.hydrator.flush(self.queue.id, placement.partition.clone(), items)?;
			}
		}
		Ok(())
	}

	fn flush_pending(&mut self) -> Result<(), ValueError> {
		for (partition, items) in self.pending.iter_mut() {
			self.admitted += self.hydrator.flush(self.queue.id, partition.clone(), items)?;
		}
		Ok(())
	}
}

fn load_shape(
	catalog: &Catalog,
	txn: &mut Transaction<'_>,
	queue: &Queue,
	row: &EncodedQueueRow,
) -> Result<RowShape, ValueError> {
	let shape_id = row.shape_id();
	catalog.get_or_load_row_shape(shape_id, txn)?
		.ok_or_else(|| internal_error!("RowShape with id {:?} not found for queue {}", shape_id, queue.name))
}
