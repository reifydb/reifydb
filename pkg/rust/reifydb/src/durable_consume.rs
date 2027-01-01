// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::{
	mem::take,
	sync::{Arc, OnceLock},
};

use reifydb_codec::row::{layout::RowLayout, view::Row};
use reifydb_model::internal_error;
#[cfg(not(reifydb_single_threaded))]
use reifydb_sub_subscription_durable::consumer::callback::CallbackThread;
use reifydb_sub_subscription_durable::consumer::{
	DurableSubscriptionConsumers,
	request::{Acknowledgement, ConsumeOptions, ConsumeRequest},
};
use reifydb_subscription::delivery::{DurableConsumerId, DurableDelivery, DurableSubscriptionDelivery};
use reifydb_value::{
	error::{Diagnostic, ValueError},
	value::{Value, duration::Duration, identity::IdentityId, queue::claim_count::ClaimCount, uuid::Uuid7},
};

const TOKEN_COLUMN: &str = "token";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum DurableAcknowledge {
	#[default]
	PerBatch,
	PerRecord,
}

#[derive(Debug, Clone, Default)]
pub struct DurableConsumeOptions {
	pub batch: Option<ClaimCount>,
	pub lease_ttl: Option<Duration>,
	pub acknowledge: DurableAcknowledge,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DurableMark {
	Accept,
	Release,
	Reject,
}

#[derive(Debug, Clone, PartialEq)]
pub struct DurableRecord {
	pub token: String,
	pub values: Vec<(String, Value)>,
}

impl DurableRecord {
	pub fn value(&self, column: &str) -> Option<&Value> {
		self.values.iter().find(|(name, _)| name == column).map(|(_, value)| value)
	}
}

pub struct DurableConsumer {
	id: String,
	connection: Uuid7,
	consumers: DurableSubscriptionConsumers,
	state: Arc<ConsumerState>,
}

#[derive(Default)]
struct ConsumerState {
	close_reason: OnceLock<Diagnostic>,
}

impl DurableConsumer {
	pub(crate) fn start<F>(
		consumers: DurableSubscriptionConsumers,
		connection: Uuid7,
		identity: IdentityId,
		subscription: &str,
		worker: &str,
		options: DurableConsumeOptions,
		callback: F,
	) -> Result<Self, ValueError>
	where
		F: Fn(&DurableRecord) -> DurableMark + Send + Sync + 'static,
	{
		let state = Arc::new(ConsumerState::default());
		let delivery: Arc<dyn DurableSubscriptionDelivery> = Arc::new(CallbackDelivery {
			consumers: consumers.clone(),
			connection,
			acknowledge: options.acknowledge,
			callback,
			state: state.clone(),
		});
		#[cfg(not(reifydb_single_threaded))]
		let delivery = CallbackThread::start(&consumers, connection, subscription, delivery)?;
		let request = ConsumeRequest {
			subscription: subscription.to_string(),
			worker: worker.to_string(),
			options: ConsumeOptions {
				batch: options.batch,
				lease_ttl: options.lease_ttl,
			},
		};
		let consuming = consumers
			.consume_blocking(connection, identity, request, delivery)?
			.map_err(|refusal| ValueError(Box::new(refusal)))?;

		Ok(Self {
			id: consuming.consumer.format(),
			connection,
			consumers,
			state,
		})
	}

	pub fn durable_consumer_id(&self) -> &str {
		&self.id
	}

	pub fn durable_close_reason(&self) -> Option<&Diagnostic> {
		self.state.close_reason.get()
	}

	pub fn durable_cancel(&self) {
		self.consumers.close_connection(self.connection);
	}
}

struct CallbackDelivery<F> {
	consumers: DurableSubscriptionConsumers,
	connection: Uuid7,
	acknowledge: DurableAcknowledge,
	callback: F,
	state: Arc<ConsumerState>,
}

impl<F> CallbackDelivery<F>
where
	F: Fn(&DurableRecord) -> DurableMark + Send + Sync + 'static,
{
	fn process(&self, consumer: DurableConsumerId, layout: &RowLayout, rows: &[Row]) -> Result<(), ValueError> {
		let mut marks = Acknowledgement::default();
		for row in rows {
			if !self.consumers.is_live(self.connection, consumer) {
				return Ok(());
			}
			let record = record_of(layout, row)?;
			let mark = (self.callback)(&record);
			mark_token(&mut marks, mark, record.token);
			if self.acknowledge == DurableAcknowledge::PerRecord {
				self.save(consumer, take(&mut marks))?;
			}
		}
		if self.acknowledge == DurableAcknowledge::PerBatch {
			self.save(consumer, marks)?;
		}
		Ok(())
	}

	fn save(&self, consumer: DurableConsumerId, marks: Acknowledgement) -> Result<(), ValueError> {
		self.consumers
			.acknowledge_blocking(self.connection, consumer, marks)?
			.map_err(|refusal| ValueError(Box::new(refusal)))?;
		Ok(())
	}
}

impl<F> DurableSubscriptionDelivery for CallbackDelivery<F>
where
	F: Fn(&DurableRecord) -> DurableMark + Send + Sync + 'static,
{
	fn deliver_records(
		&self,
		consumer: DurableConsumerId,
		layout: Arc<RowLayout>,
		rows: Vec<Row>,
	) -> DurableDelivery {
		self.process(consumer, &layout, &rows).unwrap_or_else(|error| {
			panic!("in-process durable consumer {} failed: {}", consumer.format(), error)
		});
		DurableDelivery::Delivered
	}

	fn deliver_closed(&self, _consumer: DurableConsumerId, reason: Option<Diagnostic>) -> DurableDelivery {
		if let Some(reason) = reason {
			self.state.close_reason.get_or_init(|| reason);
		}
		self.consumers.close_connection(self.connection);
		DurableDelivery::Delivered
	}

	fn is_busy(&self) -> bool {
		false
	}
}

fn mark_token(marks: &mut Acknowledgement, mark: DurableMark, token: String) {
	match mark {
		DurableMark::Accept => marks.accept.push(token),
		DurableMark::Release => marks.release.push(token),
		DurableMark::Reject => marks.reject.push(token),
	}
}

fn record_of(layout: &RowLayout, row: &Row) -> Result<DurableRecord, ValueError> {
	let values: Vec<(String, Value)> =
		layout.columns().iter().map(|column| (column.name.to_string(), row.value(column.slot))).collect();
	let token = match values.iter().find(|(name, _)| name == TOKEN_COLUMN) {
		Some((_, Value::Utf8(token))) => token.clone(),
		other => return Err(internal_error!("a durable record must carry a utf8 token, got {:?}", other)),
	};
	Ok(DurableRecord {
		token,
		values,
	})
}
