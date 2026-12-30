// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use std::sync::Arc;

use reifydb_codec::row::{
	layout::{LayoutColumn, RowLayout},
	view::Row,
};
use reifydb_model::{
	interface::catalog::{
		ephemeral_subscription::{EphemeralSubscriptionInspector, EphemeralSubscriptionStats},
		id::ephemeral_subscription::EphemeralSubscriptionId,
	},
	internal_error,
};
use reifydb_subscription::store::{EphemeralSubscriptionStore, commits::Commits};
use reifydb_transaction_api::staged::StagedBatch;
use reifydb_value::{
	error::ValueError,
	value::{
		Value,
		system_columns::SystemColumn,
		value_type::{ValueType, field::FieldType},
	},
};

const OP_COLUMN: &str = "#op";

pub(crate) struct EphemeralSubscriptionInspectorImpl {
	pub(crate) store: Arc<EphemeralSubscriptionStore>,
}

impl EphemeralSubscriptionInspector for EphemeralSubscriptionInspectorImpl {
	fn active_ephemeral_subscriptions(&self) -> Vec<EphemeralSubscriptionId> {
		self.store.active_ephemeral_subscriptions()
	}

	fn ephemeral_subscription_stats(&self) -> Vec<EphemeralSubscriptionStats> {
		self.store.ephemeral_subscription_stats()
	}

	fn inspect(&self, id: EphemeralSubscriptionId) -> Result<Option<(RowLayout, Vec<Row>)>, ValueError> {
		let staged: Vec<StagedBatch> =
			self.store.drain(&id, Commits::new(usize::MAX)).into_iter().flatten().collect();
		let Some(StagedBatch {
			layout: first,
			..
		}) = staged.first()
		else {
			if !self.store.contains(&id) {
				return Ok(None);
			}
			return Ok(Some((
				RowLayout::overlay([(OP_COLUMN.to_string(), FieldType::from(ValueType::Uint8))])?,
				Vec::new(),
			)));
		};
		let user: Vec<&LayoutColumn> = first.user_columns().collect();
		let system: Vec<&LayoutColumn> = first
			.columns()
			.iter()
			.filter(|column| SystemColumn::from_name(&column.name).is_some())
			.filter(|column| {
				staged.iter().all(|batch| batch.rows.is_empty())
					|| staged.iter().any(
						|StagedBatch {
						         layout,
						         rows,
						         ..
						 }| {
							layout.columns()
								.iter()
								.find(|found| found.name == column.name)
								.is_some_and(|found| {
									rows.iter().any(|row| {
										!matches!(
											row.value(found.slot),
											Value::None { .. }
										)
									})
								})
						},
					)
			})
			.collect();
		let mut output: Vec<(String, FieldType)> =
			user.iter().map(|column| (column.name.clone(), column.field_type.clone())).collect();
		output.push((OP_COLUMN.to_string(), FieldType::from(ValueType::Uint8)));
		output.extend(system.iter().map(|column| (column.name.clone(), column.field_type.clone())));
		let mut rows = Vec::new();
		for StagedBatch {
			op,
			layout,
			rows: staged_rows,
			..
		} in &staged
		{
			let slots = user
				.iter()
				.chain(system.iter())
				.map(|column| {
					layout.columns()
						.iter()
						.find(|found| found.name == column.name)
						.map(|found| found.slot)
						.ok_or_else(|| {
							internal_error!(
								"staged rows of subscription {} have no column {}",
								id.0,
								column.name
							)
						})
				})
				.collect::<Result<Vec<_>, ValueError>>()?;
			let (user_slots, system_slots) = slots.split_at(user.len());
			for row in staged_rows {
				let overlay = user_slots
					.iter()
					.map(|slot| row.value(*slot))
					.chain([Value::Uint8(op.as_u8())])
					.chain(system_slots.iter().map(|slot| row.value(*slot)))
					.collect();
				rows.push(Row::new(Default::default(), overlay));
			}
		}
		Ok(Some((RowLayout::overlay(output)?, rows)))
	}
}
