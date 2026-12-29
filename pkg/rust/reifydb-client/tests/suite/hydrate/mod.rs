// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#![cfg(not(reifydb_single_threaded))]

use std::{future::Future, sync::Arc};

use reifydb::{Database, ServerRuntimeConfig, WithSubsystem, server};
use reifydb_client::{
	ChangeKind, EphemeralSubscribeItem, EphemeralSubscriptionConfig, GrpcClient, GrpcEphemeralSubscription,
	ResultSetChange, WireFormat, WsClient, WsEphemeralSubscription,
};
use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		duration::Duration,
		ephemeral_subscription::{hydrate_rows::HydrateRows, rows_max::RowsMax},
	},
};
use tokio::{runtime::Runtime, time::timeout};

mod cases;
mod old_option;

#[derive(Clone, Copy, Debug)]
pub enum Protocol {
	Ws,
	Grpc,
}

pub enum Client {
	Ws(WsClient),
	Grpc(GrpcClient),
}

pub enum Subscription {
	Ws(WsEphemeralSubscription),
	Grpc(GrpcEphemeralSubscription),
}

pub type Message = Vec<(ChangeKind, Vec<i32>)>;

pub struct Fixture {
	pub db: Arc<Database>,
	pub client: Client,
}

pub fn run<F, Fut>(protocol: Protocol, case: F)
where
	F: FnOnce(Fixture) -> Fut,
	Fut: Future<Output = ()>,
{
	let runtime = Runtime::new().unwrap();
	let db = Arc::new(database());
	runtime.block_on(async {
		let client = connect(protocol, &db).await;
		case(Fixture {
			db: db.clone(),
			client,
		})
		.await;
	});
}

pub fn database() -> Database {
	let db = server::memory()
		.with_runtime_config(ServerRuntimeConfig::default())
		.with_flow(|flow| flow)
		.with_grpc(|grpc| grpc.admin_bind_addr("[::1]:0"))
		.with_ws(|ws| ws.admin_bind_addr("::1:0"))
		.build()
		.unwrap();
	for rql in [
		"CREATE AUTHENTICATION METHOD token WITH { ttl: forever }",
		"CREATE AUTHENTICATION FOR root { method: token; token: 'secret' }",
		"CREATE NAMESPACE app",
		"CREATE TABLE app::t { id: int32, n: int32 }",
	] {
		db.admin_as_root(rql, Params::None).unwrap();
	}
	db
}

async fn connect(protocol: Protocol, db: &Database) -> Client {
	match protocol {
		Protocol::Ws => {
			let port = db.sub_server_ws().unwrap().admin_port().unwrap();
			let mut client =
				WsClient::connect(&format!("ws://[::1]:{port}"), WireFormat::Rbcf).await.unwrap();
			client.authenticate("secret").await.unwrap();
			Client::Ws(client)
		}
		Protocol::Grpc => {
			let port = db.sub_server_grpc().unwrap().admin_port().unwrap();
			let mut client =
				GrpcClient::connect(&format!("http://[::1]:{port}"), WireFormat::Rbcf).await.unwrap();
			client.authenticate("secret");
			Client::Grpc(client)
		}
	}
}

pub fn rows(hydrate: Option<u64>, rows_max: Option<u64>) -> EphemeralSubscriptionConfig {
	EphemeralSubscriptionConfig {
		hydrate: hydrate.map(HydrateRows::new),
		rows_max: rows_max.map(RowsMax::new),
		throttle: None,
		linger: None,
	}
}

impl Fixture {
	pub fn write(&self, rql: &str) {
		self.db.command_as_root(rql, Params::None).unwrap();
	}

	pub fn insert(&self, ids: impl IntoIterator<Item = i32>) {
		let rows: Vec<String> = ids.into_iter().map(|id| format!("{{ id: {id}, n: 0 }}")).collect();
		self.write(&format!("INSERT app::t [{}]", rows.join(", ")));
	}

	pub async fn subscribe(&self, rql: &str, config: EphemeralSubscriptionConfig) -> Subscription {
		self.try_subscribe(rql, config).await.unwrap()
	}

	pub async fn try_subscribe(
		&self,
		rql: &str,
		config: EphemeralSubscriptionConfig,
	) -> Result<Subscription, ValueError> {
		let items = [EphemeralSubscribeItem::new(rql, config)];
		Ok(match &self.client {
			Client::Ws(client) => Subscription::Ws(client.ephemeral_subscribe(&items).await?.remove(0)),
			Client::Grpc(client) => Subscription::Grpc(client.ephemeral_subscribe(&items).await?.remove(0)),
		})
	}
}

impl Subscription {
	pub async fn result_sets(&mut self) -> Option<Vec<ResultSetChange>> {
		let wait = Duration::from_seconds(5).unwrap().to_std();
		match self {
			Subscription::Ws(sub) => {
				timeout(wait, sub.ephemeral_recv()).await.ok().flatten().map(|change| change.changes)
			}
			Subscription::Grpc(sub) => {
				timeout(wait, sub.ephemeral_recv()).await.ok().flatten().map(|change| change.changes)
			}
		}
	}

	pub async fn message(&mut self) -> Message {
		let result_sets = self.result_sets().await.expect("no message arrived in time");
		result_sets
			.iter()
			.map(|change| {
				let ids = change
					.result_set
					.to_rows()
					.iter()
					.map(|row| match row.iter().find(|(name, _)| name == "id") {
						Some((_, Value::Int32(id))) => *id,
						other => panic!("a row has no int32 id: {other:?}"),
					})
					.collect();
				(change.kind, ids)
			})
			.collect()
	}
}
