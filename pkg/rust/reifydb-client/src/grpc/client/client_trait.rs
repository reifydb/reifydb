// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_value::{error::ValueError, params::Params};
use serde_json::Value as JsonValue;

use crate::{
	AdminResult, ChangePayload, CommandResult, LoginResult, QueryResult, WireFormat,
	client::{EphemeralSubscription as ClientEphemeralSubscription, ReifyClient},
	ephemeral_subscription::EphemeralSubscribeItem,
	grpc::client::{GrpcClient, GrpcEphemeralSubscriptionAdapter},
};

#[async_trait::async_trait]
impl ClientEphemeralSubscription for GrpcEphemeralSubscriptionAdapter {
	fn ephemeral_subscription_id(&self) -> &str {
		self.inner.ephemeral_subscription_id()
	}

	async fn ephemeral_recv(&mut self) -> Option<ChangePayload> {
		let change = self.inner.ephemeral_recv().await?;
		Some(ChangePayload {
			ephemeral_subscription_id: self.inner.ephemeral_subscription_id().to_string(),
			content_type: "application/vnd.reifydb.grpc".to_string(),
			body: JsonValue::Null,
			changes: change.changes,
			decode_error: change.decode_error,
		})
	}
}

#[async_trait::async_trait]
impl ReifyClient for GrpcClient {
	fn wire_format(&self) -> WireFormat {
		self.format
	}

	fn is_authenticated(&self) -> bool {
		self.token.is_some()
	}

	async fn authenticate(&mut self, token: &str) -> Result<(), ValueError> {
		GrpcClient::authenticate(self, token);
		Ok(())
	}

	async fn login_with_password(&mut self, identifier: &str, password: &str) -> Result<LoginResult, ValueError> {
		GrpcClient::login_with_password(self, identifier, password).await
	}

	async fn login_with_token(&mut self, token: &str) -> Result<LoginResult, ValueError> {
		GrpcClient::login_with_token(self, token).await
	}

	async fn logout(&mut self) -> Result<(), ValueError> {
		GrpcClient::logout(self).await
	}

	async fn admin(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		GrpcClient::admin(self, rql, params).await
	}

	async fn admin_with_meta(&self, rql: &str, params: Option<Params>) -> Result<AdminResult, ValueError> {
		GrpcClient::admin_with_meta(self, rql, params).await
	}

	async fn command(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		GrpcClient::command(self, rql, params).await
	}

	async fn command_with_meta(&self, rql: &str, params: Option<Params>) -> Result<CommandResult, ValueError> {
		GrpcClient::command_with_meta(self, rql, params).await
	}

	async fn query(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		GrpcClient::query(self, rql, params).await
	}

	async fn query_with_meta(&self, rql: &str, params: Option<Params>) -> Result<QueryResult, ValueError> {
		GrpcClient::query_with_meta(self, rql, params).await
	}

	async fn call(&self, name: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		GrpcClient::call(self, name, params).await
	}

	async fn call_with_meta(&self, name: &str, params: Option<Params>) -> Result<CommandResult, ValueError> {
		GrpcClient::call_with_meta(self, name, params).await
	}

	async fn ephemeral_subscribe<'a>(
		&self,
		items: &[EphemeralSubscribeItem<'a>],
	) -> Result<Vec<Box<dyn ClientEphemeralSubscription>>, ValueError> {
		Ok(GrpcClient::ephemeral_subscribe(self, items)
			.await?
			.into_iter()
			.map(|inner| {
				Box::new(GrpcEphemeralSubscriptionAdapter {
					inner,
				}) as Box<dyn ClientEphemeralSubscription>
			})
			.collect())
	}

	async fn ephemeral_unsubscribe(&self, ephemeral_subscription_ids: &[&str]) -> Result<(), ValueError> {
		GrpcClient::ephemeral_unsubscribe(self, ephemeral_subscription_ids).await
	}
}
