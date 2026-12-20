// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_value::value::Value;

use crate::scenario::{
	dataset::{Dataset, RowCount, TableSeed},
	profile::{SCALES, StopCondition, THREADS, scaled_matrix},
	query::{NamedQuery, QueryTemplate},
	scenario::Scenario,
	scenarios::{NAMESPACE, create_namespace, drop_namespace, join::ORDERS_PER_CUSTOMER},
};

pub const ITERATIONS: u64 = 20_000;

const ORDERS_COLUMNS: &[&str] = &["id", "customer_id", "amount"];

fn create_orders() -> String {
	format!("create table {}::orders {{ id: int64, customer_id: int64, amount: int32 }}", NAMESPACE)
}

fn order_row(index: u64, scale: u64) -> Vec<Value> {
	vec![
		Value::Int64(index as i64),
		Value::Int64((index % scale.max(1)) as i64),
		Value::Int32(((index.wrapping_mul(17)) % 10_000) as i32),
	]
}

pub fn scenario() -> Scenario {
	Scenario {
		name: "key",
		description: "Distinct, aggregate by, sort and sort then take over a seeded orders table",
		dataset: Dataset::generated(
			vec![create_namespace(), create_orders()],
			vec![TableSeed {
				table: "bench::orders",
				columns: ORDERS_COLUMNS,
				count: RowCount::ScaledTimes(ORDERS_PER_CUSTOMER),
				row: order_row,
			}],
		),
		queries: vec![
			NamedQuery::query(
				"distinct",
				QueryTemplate::Fixed(format!("from {}::orders distinct {{ customer_id }}", NAMESPACE)),
			),
			NamedQuery::query(
				"aggregate",
				QueryTemplate::Fixed(format!(
					"from {}::orders aggregate {{ math::sum(amount) }} by {{ customer_id }}",
					NAMESPACE
				)),
			),
			NamedQuery::query(
				"sort",
				QueryTemplate::Fixed(format!("from {}::orders sort {{ amount }}", NAMESPACE)),
			),
			NamedQuery::query(
				"top_k",
				QueryTemplate::Fixed(format!("from {}::orders sort {{ amount }} take 10", NAMESPACE)),
			),
		],
		profiles: scaled_matrix(&THREADS, &SCALES, StopCondition::Iterations(ITERATIONS)),
		teardown: vec![drop_namespace()],
	}
}
