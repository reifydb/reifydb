// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

pub use reifydb_auth as auth;
pub use reifydb_auth::error::AuthError;
pub use reifydb_catalog_api::error::CatalogError;
pub use reifydb_codec::result_set::{
	ResultSet,
	extract::ResultSetError,
	from_rows::{FromRows, FromRowsError},
	row::{ResultSetRow, ResultSetRows},
	rows::Rows,
};
pub use reifydb_core as core;
#[cfg(feature = "sub_server")]
pub use reifydb_core::actors::server::Operation;
pub use reifydb_core::event::EventBus;
pub use reifydb_derive as derive;
pub use reifydb_derive::FromRows;
pub use reifydb_engine_api as engine;
pub use reifydb_engine_api::error::EngineError;
pub use reifydb_engine_impl as engine_impl;
pub use reifydb_export as export;
pub use reifydb_export::{
	error::ExportError,
	options::{ExportOptions, ObjectKind},
};
pub use reifydb_extension as extension;
pub use reifydb_extension::error::ExtensionError;
#[cfg(feature = "sub_flow")]
pub use reifydb_flow_async::error::FlowAsyncError;
#[cfg(feature = "sub_flow")]
pub use reifydb_flow_async::operator::{BoxedHostOperator, HostOperator};
pub use reifydb_model::{
	error::CoreError,
	interface::catalog::{
		config::{ConfigKey, GetConfig},
		ephemeral_subscription::EphemeralSubscriptionRows,
	},
};
pub use reifydb_policy as policy;
pub use reifydb_policy::error::PolicyError;
pub use reifydb_profiler as profiler;
pub use reifydb_remote_proxy as remote_proxy;
#[cfg(feature = "column")]
pub use reifydb_store_column as column;
#[cfg(feature = "column")]
pub use reifydb_store_column::error::StoreColumnError;
pub use reifydb_store_column_api as column_api;
#[cfg(feature = "column")]
pub use vortex_array;

pub use crate::{
	api::{
		migration::{Migration, MigrationSource, MigrationStatement},
		*,
	},
	builder::{
		DatabaseBuilder, Embedded, EmbeddedBuilder, EmbeddedRuntimeConfig, Engine, InterceptBuilder, Memory,
		Server, ServerBuilder, ServerRuntimeConfig, Sqlite, WithInterceptorBuilder, WithSubsystem,
	},
	context::{RuntimeProvider, SyncContext, SystemContext},
	database::Database,
	health::HealthMonitor,
};
pub mod catalog {
	pub use reifydb_catalog_api::*;
	pub use reifydb_catalog_impl::{
		CatalogStore, CatalogVersion, bootstrap, cache, cache_of, new_catalog, row_sequence, store, system,
		test_utils, testing_catalog,
	};
}
pub mod routine {
	pub use reifydb_routine::{function, procedure};
	pub use reifydb_routine_abi as abi;
}
pub use reifydb_routine::{function, procedure};
pub mod rql {
	pub mod compiler {
		pub use reifydb_rql_compiler::*;
		pub use reifydb_rql_expression_compile::expression;
	}
	pub use reifydb_rql_evaluate as evaluate;
	pub use reifydb_rql_expression as expression;
	pub use reifydb_rql_graphql as graphql;
	pub use reifydb_rql_plan as plan;
	pub use reifydb_rql_syntax as syntax;
}
pub use reifydb_rql_plan::error::RqlError;
pub use reifydb_runtime as runtime;
pub use reifydb_runtime::{
	Runtime, RuntimeHandle,
	actor::{
		mailbox::ActorRef,
		system::{ActorSpawner, ActorSystem},
	},
	config::RuntimeConfig,
	context::clock::{Clock, MockClock},
	pool::PoolConfig,
};
pub use reifydb_sdk::error::SdkError;
pub use reifydb_sqlite as sqlite;
pub use reifydb_sqlite::{SqliteConfig, error::SqliteError};
pub use reifydb_store_api::operator::error::StoreOperatorError;
pub use reifydb_store_commit::store::CommitStore;
pub use reifydb_store_multi as multi_storage;
pub use reifydb_store_single as single_storage;
pub mod store {
	pub mod operator {
		pub use reifydb_store_operator::config::{BufferLimits, BufferedDiskConfig, MemoryOnlyConfig};
	}
}
pub mod sub {
	#[cfg(feature = "sub_flow")]
	pub use reifydb_flow as flow;
	pub use reifydb_sub_api as api;
}
pub use reifydb_core::wal::sync::WalMode;
#[cfg(feature = "sub_console")]
pub use reifydb_sub_console as sub_console;
pub use reifydb_sub_core as sub_core;
#[cfg(feature = "sub_flow")]
pub use reifydb_sub_flow as sub_flow;
#[cfg(feature = "sub_flow")]
pub use reifydb_sub_flow::error::SubFlowError;
pub use reifydb_sub_metrics as sub_metrics;
#[cfg(feature = "sub_server")]
pub use reifydb_sub_server as sub_server;
#[cfg(feature = "sub_server")]
pub use reifydb_sub_server::interceptor::{
	Protocol, RequestContext, RequestInterceptor, RequestInterceptorChain, RequestMetadata, ResponseContext,
};
#[cfg(feature = "sub_server_graphql")]
pub use reifydb_sub_server_graphql as sub_server_graphql;
#[cfg(feature = "sub_server_grpc")]
pub use reifydb_sub_server_grpc as sub_server_grpc;
#[cfg(all(feature = "sub_server_grpc", not(reifydb_single_threaded)))]
pub use reifydb_sub_server_grpc::error::SubServerGrpcError;
#[cfg(feature = "sub_server_http")]
pub use reifydb_sub_server_http as sub_server_http;
#[cfg(all(feature = "sub_server_http", not(reifydb_single_threaded)))]
pub use reifydb_sub_server_http::error::SubServerHttpError;
#[cfg(feature = "sub_server_otel")]
pub use reifydb_sub_server_otel as sub_server_otel;
#[cfg(feature = "sub_server_ws")]
pub use reifydb_sub_server_ws as sub_server_ws;
#[cfg(feature = "column")]
pub use reifydb_sub_store as sub_store;
#[cfg(feature = "column")]
pub use reifydb_sub_store::column::error::SubStoreError;
#[cfg(feature = "sub_flow")]
pub use reifydb_sub_subscription_durable as sub_subscription_durable;
#[cfg(feature = "sub_flow")]
pub use reifydb_sub_subscription_ephemeral as sub_subscription_ephemeral;
#[cfg(not(reifydb_single_threaded))]
pub use reifydb_sub_task as sub_task;
#[cfg(feature = "sub_tracing")]
pub use reifydb_sub_tracing as sub_tracing;
pub use reifydb_subscription as subscription;
pub use reifydb_transaction_api as transaction;
pub use reifydb_transaction_api::{
	error::TransactionError, multi::transaction::MultiTransaction, single::SingleTransaction,
};
pub use reifydb_transaction_impl as transaction_impl;
pub use reifydb_value::{
	error::ValueError,
	params::Params,
	value::{
		Value,
		ephemeral_subscription::{hydrate_rows::HydrateRows, rows_max::RowsMax},
		identity::IdentityId,
		iso::{IsoDate, IsoDateTime, IsoDuration, IsoTime},
		ordered_f32::OrderedF32,
		ordered_f64::OrderedF64,
		try_from::{FromValueError, TryFromValue, TryFromValueCoerce},
		value_type::ValueType,
	},
};
pub use reifydb_wal as wal;
pub use reifydb_wal::error::WalError;

#[cfg(feature = "testing")]
pub use crate::builder::{DatabaseOptions, build_database, database_builder};
#[cfg(feature = "sub_flow")]
pub use crate::database::ephemeral_subscribe::ephemeral_subscribe_on;
#[cfg(feature = "sub_flow")]
pub use crate::durable_consume::{
	DurableAcknowledge, DurableConsumeOptions, DurableConsumer, DurableMark, DurableRecord,
};
#[cfg(feature = "sub_flow")]
pub use crate::ephemeral_subscribe::EphemeralSubscription;
pub use crate::session::{AsyncSession, Session};
#[cfg(feature = "sub_flow")]
pub use crate::settle::CaughtUp;
#[cfg(all(feature = "sub_flow", reifydb_dst))]
pub use crate::settle::{SettleBudget, Settled};
