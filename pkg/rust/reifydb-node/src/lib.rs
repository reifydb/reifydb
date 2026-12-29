// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

#[cfg(reifydb_dst)]
compile_error!(
	"reifydb-node cannot be built under REIFYDB_DST: napi runs sync methods on the JS thread and \
	 polls async ones on its own runtime, which the Rc-backed dst executor cannot survive"
);

use std::{collections::HashMap, path::PathBuf, sync::Arc};

use napi::{
	Error as NapiError,
	bindgen_prelude::{Buffer, Either},
};
use napi_derive::napi;
use reifydb::{
	Database, IdentityId, Migration, MigrationSource, ResultSet as CoreResultSet, WithSubsystem,
	auth::service::AuthResponse,
	core::actors::server::method_not_enabled_reason,
	embedded,
	model::interface::catalog::{
		ephemeral_subscription::{EphemeralSubscribeOptions, EphemeralSubscriptionRows},
		id::ephemeral_subscription::EphemeralSubscriptionId,
	},
};
use reifydb_codec::json::to::convert_result_sets;
use reifydb_sub_server::wire::{WireParams, WireValue};
use reifydb_value::{
	params::Params,
	value::{
		Value,
		duration::Duration,
		ephemeral_subscription::{hydrate_rows::HydrateRows, rows_max::RowsMax},
		system_columns::SystemColumn,
		uuid::Uuid7,
	},
};
use serde_json::{Value as JsonValue, json, to_string as json_to_string, to_value};
use tokio::task::spawn_blocking;
use uuid::Uuid;

pub mod ephemeral_subscription;

use reifydb::ValueError;

use crate::ephemeral_subscription::{EphemeralSubscriptions, sink::NodePush};

#[napi]
#[derive(Clone)]
pub struct ReifydbNode {
	db: Arc<Database>,
	ephemeral_subscriptions: Arc<EphemeralSubscriptions>,
}

#[napi(object)]
pub struct ParamValue {
	pub r#type: JsonValue,
	pub value: JsonValue,
}

#[napi(object)]
pub struct EphemeralSubscribeOptionsInput {
	pub hydrate: Option<i64>,
	#[napi(js_name = "maxRows")]
	pub rows_max: Option<i64>,
	pub throttle: Option<ParamValue>,
	pub linger: Option<ParamValue>,
}

#[napi(object)]
pub struct EphemeralSubscriptionInput {
	pub query: String,
	pub params: Option<ParamsInput>,
	pub options: Option<EphemeralSubscribeOptionsInput>,
}

#[napi(object)]
pub struct Column {
	pub name: String,
	pub r#type: JsonValue,
	pub payload: Vec<JsonValue>,
}

#[napi(object)]
pub struct ResultSet {
	pub columns: Vec<Column>,
	pub row_numbers: Vec<String>,
}

/// What one [`ReifydbNode::tick`] produced.
///
/// `envelopes` are byte-identical to the binary frames the WebSocket transport sends, so the same
/// client decoder reads them. A close is a value rather than an encoded frame: it carries one id
/// and no offsets, so there is nothing a second encoder could get subtly wrong.
#[napi(object)]
pub struct EphemeralSubscriptionTick {
	pub envelopes: Vec<Buffer>,
	pub closed: Vec<String>,
}

fn result_sets_to_napi(result_sets: &[CoreResultSet]) -> Result<Vec<ResultSet>, NapiError> {
	let converted = convert_result_sets(result_sets).map_err(|e| NapiError::from_reason(format!("{e:?}")))?;
	result_sets
		.iter()
		.zip(converted)
		.map(|(core, result_set)| {
			Ok(ResultSet {
				row_numbers: core.column(SystemColumn::RowNumbers.name()).map_or_else(
					Vec::new,
					|values| {
						values.filter_map(|value| match value {
							Value::Uint64(rn) => Some(rn.to_string()),
							_ => None,
						})
						.collect()
					},
				),
				columns: result_set
					.columns
					.into_iter()
					.filter(|column| column.name != SystemColumn::RowNumbers.name())
					.map(|column| Column {
						name: column.name,
						r#type: to_value(&column.r#type)
							.expect("value type is always representable as JSON"),
						payload: column.payload,
					})
					.collect(),
			})
		})
		.collect()
}

type ParamsInput = Either<Vec<ParamValue>, HashMap<String, ParamValue>>;

fn parse_params(params: Option<ParamsInput>) -> Result<Params, NapiError> {
	let wire = match params {
		None => return Ok(Params::None),
		Some(Either::A(items)) => WireParams::Ordinal(
			items.into_iter()
				.enumerate()
				.map(|(index, value)| to_wire_value(&format!("${}", index + 1), value))
				.collect::<Result<_, NapiError>>()?,
		),
		Some(Either::B(map)) => WireParams::Named(
			map.into_iter()
				.map(|(name, value)| -> Result<_, NapiError> {
					let wire = to_wire_value(&format!("${name}"), value)?;
					Ok((name, wire))
				})
				.collect::<Result<_, NapiError>>()?,
		),
	};
	wire.into_params().map_err(NapiError::from_reason)
}

fn to_wire_value(parameter: &str, param: ParamValue) -> Result<WireValue, NapiError> {
	WireValue::parse(&param.r#type, param.value)
		.map_err(|e| NapiError::from_reason(format!("parameter {parameter}: unknown type: {e}")))
}

fn parse_options(options: Option<EphemeralSubscribeOptionsInput>) -> Result<EphemeralSubscribeOptions, NapiError> {
	let Some(options) = options else {
		return Ok(EphemeralSubscribeOptions::default());
	};
	let rows = EphemeralSubscriptionRows {
		hydrate: parse_rows("hydrate", options.hydrate)?.map(HydrateRows::new),
		rows_max: parse_rows("max_rows", options.rows_max)?.map(RowsMax::new),
	};
	Ok(EphemeralSubscribeOptions {
		rows,
		throttle: options.throttle.map(|value| parse_duration("throttle", value)).transpose()?,
		linger: options.linger.map(|value| parse_duration("linger", value)).transpose()?,
	})
}

fn parse_rows(option: &str, rows: Option<i64>) -> Result<Option<u64>, NapiError> {
	rows.map(|rows| {
		u64::try_from(rows).map_err(|_| {
			NapiError::from_reason(format!("option {option}: must not be negative, got {rows}"))
		})
	})
	.transpose()
}

fn parse_duration(option: &str, value: ParamValue) -> Result<Duration, NapiError> {
	to_wire_value(option, value)?.into_duration(option).map_err(NapiError::from_reason)
}

impl ReifydbNode {
	pub fn new(migrations: impl Into<MigrationSource>) -> Result<Self, ValueError> {
		let db = embedded::memory().with_flow(|flow| flow).with_migrations(migrations).build()?;
		Self::from_database(db)
	}

	/// Binds a built database to a subscription transport. Every entry point goes through here so
	/// none of them can hand back a node whose subscriptions were never wired up.
	pub fn from_database(db: Database) -> Result<Self, ValueError> {
		let ephemeral_subscriptions = EphemeralSubscriptions::new(&db)?;
		Ok(Self {
			db: Arc::new(db),
			ephemeral_subscriptions: Arc::new(ephemeral_subscriptions),
		})
	}
}

#[napi(object)]
pub struct MigrationEntry {
	pub dir: Option<String>,
	pub name: Option<String>,
	pub statements: Option<Vec<String>>,
	pub rollback: Option<Vec<String>>,
}

fn migration_source(entry: MigrationEntry) -> MigrationSource {
	match entry.dir {
		Some(dir) => MigrationSource::Directory(PathBuf::from(dir)),
		None => {
			let name = entry.name.unwrap_or_default();
			let statements = entry.statements.unwrap_or_default();
			let migration = match entry.rollback {
				Some(rollback) => Migration::with_rollback(name, statements, rollback),
				None => Migration::new(name, statements),
			};
			MigrationSource::List(vec![migration])
		}
	}
}

#[napi(js_name = "openWithMigrations")]
pub fn open_with_migrations(entries: Vec<MigrationEntry>) -> Result<ReifydbNode, NapiError> {
	let mut builder = embedded::memory().with_flow(|flow| flow);
	if !entries.is_empty() {
		let sources = entries.into_iter().map(migration_source).collect();
		builder = builder.with_migrations(MigrationSource::Multiple(sources));
	}
	let db = builder.build().map_err(|e| NapiError::from_reason(format!("{e:?}")))?;
	ReifydbNode::from_database(db).map_err(|e| NapiError::from_reason(format!("{e:?}")))
}

#[napi]
impl ReifydbNode {
	#[napi(js_name = "adminRoot")]
	pub async fn admin_root(&self, rql: String, params: Option<ParamsInput>) -> Result<Vec<ResultSet>, NapiError> {
		let node = self.clone();
		offload(move || node.admin_root_now(rql, params)).await
	}

	#[napi(js_name = "commandRoot")]
	pub async fn command_root(
		&self,
		rql: String,
		params: Option<ParamsInput>,
	) -> Result<Vec<ResultSet>, NapiError> {
		let node = self.clone();
		offload(move || node.command_root_now(rql, params)).await
	}

	#[napi(js_name = "queryRoot")]
	pub async fn query_root(&self, rql: String, params: Option<ParamsInput>) -> Result<Vec<ResultSet>, NapiError> {
		let node = self.clone();
		offload(move || node.query_root_now(rql, params)).await
	}

	#[napi(js_name = "adminAs")]
	pub async fn admin_as(
		&self,
		identity: String,
		rql: String,
		params: Option<ParamsInput>,
	) -> Result<Vec<ResultSet>, NapiError> {
		let node = self.clone();
		offload(move || node.admin_as_now(identity, rql, params)).await
	}

	#[napi(js_name = "commandAs")]
	pub async fn command_as(
		&self,
		identity: String,
		rql: String,
		params: Option<ParamsInput>,
	) -> Result<Vec<ResultSet>, NapiError> {
		let node = self.clone();
		offload(move || node.command_as_now(identity, rql, params)).await
	}

	#[napi(js_name = "queryAs")]
	pub async fn query_as(
		&self,
		identity: String,
		rql: String,
		params: Option<ParamsInput>,
	) -> Result<Vec<ResultSet>, NapiError> {
		let node = self.clone();
		offload(move || node.query_as_now(identity, rql, params)).await
	}

	#[napi(js_name = "ephemeralSubscribeAs")]
	pub async fn ephemeral_subscribe_as(
		&self,
		identity: String,
		ephemeral_subscriptions: Vec<EphemeralSubscriptionInput>,
	) -> Result<Vec<String>, NapiError> {
		let identity = parse_identity(&identity)?;
		let queries = ephemeral_subscriptions
			.into_iter()
			.map(|subscription| {
				Ok((
					subscription.query,
					parse_params(subscription.params)?,
					parse_options(subscription.options)?,
				))
			})
			.collect::<Result<Vec<_>, NapiError>>()?;
		let ephemeral_subscription_ids = self
			.ephemeral_subscriptions
			.ephemeral_subscribe(identity, &queries)
			.await
			.map_err(|e| NapiError::from_reason(format!("{e:?}")))?
			.map_err(|e| NapiError::from_reason(format!("{e:?}")))?;
		Ok(ephemeral_subscription_ids.into_iter().map(|id| id.to_string()).collect())
	}

	#[napi]
	pub async fn ephemeral_unsubscribe(&self, ephemeral_subscription_ids: Vec<String>) -> Result<(), NapiError> {
		let ephemeral_subscription_ids = ephemeral_subscription_ids
			.iter()
			.map(|raw| parse_ephemeral_subscription_id(raw))
			.collect::<Result<Vec<_>, NapiError>>()?;
		self.ephemeral_subscriptions
			.ephemeral_unsubscribe(&ephemeral_subscription_ids)
			.await
			.map_err(|e| NapiError::from_reason(format!("{e:?}")))
	}

	#[napi(js_name = "caughtUp")]
	pub async fn caught_up(&self) -> Result<EphemeralSubscriptionTick, NapiError> {
		let node = self.clone();
		// A tick holds `Buffer`s, so only the pushes may cross the thread boundary.
		Ok(to_tick(offload(move || node.caught_up_pushes()).await?))
	}

	#[napi]
	pub async fn authenticate(
		&self,
		method: String,
		credentials: HashMap<String, String>,
	) -> Result<String, NapiError> {
		let node = self.clone();
		offload(move || node.authenticate_now(method, credentials)).await
	}
}

#[napi]
impl ReifydbNode {
	#[napi(js_name = "rootIdentity")]
	pub fn root_identity(&self) -> String {
		IdentityId::root().to_string()
	}

	#[napi]
	pub fn tick(&self) -> Result<EphemeralSubscriptionTick, NapiError> {
		Ok(to_tick(self.ephemeral_subscriptions.poll()))
	}
}

impl ReifydbNode {
	fn admin_root_now(&self, rql: String, params: Option<ParamsInput>) -> Result<Vec<ResultSet>, NapiError> {
		let params = parse_params(params)?;
		render(self.db.admin_as_root(&rql, params))
	}

	fn command_root_now(&self, rql: String, params: Option<ParamsInput>) -> Result<Vec<ResultSet>, NapiError> {
		let params = parse_params(params)?;
		render(self.db.command_as_root(&rql, params))
	}

	fn query_root_now(&self, rql: String, params: Option<ParamsInput>) -> Result<Vec<ResultSet>, NapiError> {
		let params = parse_params(params)?;
		render(self.db.query_as_root(&rql, params))
	}

	fn admin_as_now(
		&self,
		identity: String,
		rql: String,
		params: Option<ParamsInput>,
	) -> Result<Vec<ResultSet>, NapiError> {
		let identity = parse_identity(&identity)?;
		let params = parse_params(params)?;
		render(self.db.admin_as(identity, &rql, params))
	}

	fn command_as_now(
		&self,
		identity: String,
		rql: String,
		params: Option<ParamsInput>,
	) -> Result<Vec<ResultSet>, NapiError> {
		let identity = parse_identity(&identity)?;
		let params = parse_params(params)?;
		render(self.db.command_as(identity, &rql, params))
	}

	fn query_as_now(
		&self,
		identity: String,
		rql: String,
		params: Option<ParamsInput>,
	) -> Result<Vec<ResultSet>, NapiError> {
		let identity = parse_identity(&identity)?;
		let params = parse_params(params)?;
		render(self.db.query_as(identity, &rql, params))
	}

	fn caught_up_pushes(&self) -> Result<Vec<NodePush>, NapiError> {
		self.ephemeral_subscriptions.caught_up(&self.db).map_err(|e| NapiError::from_reason(format!("{e:?}")))
	}

	fn authenticate_now(&self, method: String, credentials: HashMap<String, String>) -> Result<String, NapiError> {
		self.db.auth_service()
			.authenticate(&method, credentials)
			.map(|response| auth_response_to_json(&response))
			.map_err(|e| NapiError::from_reason(format!("{e:?}")))
	}
}

async fn offload<T, F>(work: F) -> Result<T, NapiError>
where
	T: Send + 'static,
	F: FnOnce() -> Result<T, NapiError> + Send + 'static,
{
	spawn_blocking(work).await.expect("blocking task panicked")
}

fn to_tick(pushes: Vec<NodePush>) -> EphemeralSubscriptionTick {
	let mut tick = EphemeralSubscriptionTick {
		envelopes: Vec::new(),
		closed: Vec::new(),
	};
	for push in pushes {
		match push {
			NodePush::Change {
				envelope,
			} => tick.envelopes.push(envelope.into()),
			NodePush::Closed {
				ephemeral_subscription_id,
			} => tick.closed.push(ephemeral_subscription_id.to_string()),
		}
	}
	tick
}

fn render(result: Result<Vec<CoreResultSet>, ValueError>) -> Result<Vec<ResultSet>, NapiError> {
	let result_sets = result.map_err(|e| NapiError::from_reason(format!("{e:?}")))?;
	result_sets_to_napi(&result_sets)
}

fn parse_ephemeral_subscription_id(raw: &str) -> Result<EphemeralSubscriptionId, NapiError> {
	raw.parse::<u64>()
		.map(EphemeralSubscriptionId)
		.map_err(|_| NapiError::from_reason(format!("invalid subscription id: {raw}")))
}

fn parse_identity(raw: &str) -> Result<IdentityId, NapiError> {
	let uuid = Uuid::parse_str(raw).map_err(|e| NapiError::from_reason(format!("invalid identity: {e}")))?;
	Ok(IdentityId::new(Uuid7::from(uuid)))
}

fn auth_response_to_json(response: &AuthResponse) -> String {
	let json = match response {
		AuthResponse::Authenticated {
			identity,
			token,
		} => json!({"status": "authenticated", "identity": identity.to_string(), "token": token}),
		AuthResponse::Challenge {
			challenge_id,
			payload,
		} => json!({"status": "challenge", "challengeId": challenge_id, "payload": payload}),
		AuthResponse::Failed {
			reason,
		} => json!({"status": "failed", "reason": reason}),
		AuthResponse::MethodNotEnabled {
			method,
		} => json!({"status": "method_not_enabled", "reason": method_not_enabled_reason(method)}),
	};
	json_to_string(&json).expect("auth response fields are all plain strings")
}
