// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::result_set::ResultSet;
use reifydb_value::{error::ValueError, params::Params};

use crate::{
	AdminResult, ChangePayload, CommandResult, LoginResult, QueryResult, WireFormat,
	client::{EphemeralSubscription as ClientEphemeralSubscription, ReifyClient},
	ephemeral_subscription::EphemeralSubscribeItem,
	ws::client::{WsClient, WsEphemeralSubscription},
};

#[async_trait::async_trait]
impl ClientEphemeralSubscription for WsEphemeralSubscription {
	fn ephemeral_subscription_id(&self) -> &str {
		WsEphemeralSubscription::ephemeral_subscription_id(self)
	}

	async fn ephemeral_recv(&mut self) -> Option<ChangePayload> {
		WsEphemeralSubscription::ephemeral_recv(self).await
	}
}

#[async_trait::async_trait]
impl ReifyClient for WsClient {
	fn wire_format(&self) -> WireFormat {
		self.format
	}

	fn is_authenticated(&self) -> bool {
		WsClient::is_authenticated(self)
	}

	async fn authenticate(&mut self, token: &str) -> Result<(), ValueError> {
		WsClient::authenticate(self, token).await
	}

	async fn login_with_password(&mut self, identifier: &str, password: &str) -> Result<LoginResult, ValueError> {
		WsClient::login_with_password(self, identifier, password).await
	}

	async fn login_with_token(&mut self, token: &str) -> Result<LoginResult, ValueError> {
		WsClient::login_with_token(self, token).await
	}

	async fn logout(&mut self) -> Result<(), ValueError> {
		WsClient::logout(self).await
	}

	async fn admin(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		WsClient::admin(self, rql, params).await
	}

	async fn admin_with_meta(&self, rql: &str, params: Option<Params>) -> Result<AdminResult, ValueError> {
		WsClient::admin_with_meta(self, rql, params).await
	}

	async fn command(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		WsClient::command(self, rql, params).await
	}

	async fn command_with_meta(&self, rql: &str, params: Option<Params>) -> Result<CommandResult, ValueError> {
		WsClient::command_with_meta(self, rql, params).await
	}

	async fn query(&self, rql: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		WsClient::query(self, rql, params).await
	}

	async fn query_with_meta(&self, rql: &str, params: Option<Params>) -> Result<QueryResult, ValueError> {
		WsClient::query_with_meta(self, rql, params).await
	}

	async fn call(&self, name: &str, params: Option<Params>) -> Result<Vec<ResultSet>, ValueError> {
		WsClient::call(self, name, params).await
	}

	async fn call_with_meta(&self, name: &str, params: Option<Params>) -> Result<CommandResult, ValueError> {
		WsClient::call_with_meta(self, name, params).await
	}

	async fn ephemeral_subscribe<'a>(
		&self,
		items: &[EphemeralSubscribeItem<'a>],
	) -> Result<Vec<Box<dyn ClientEphemeralSubscription>>, ValueError> {
		Ok(WsClient::ephemeral_subscribe(self, items)
			.await?
			.into_iter()
			.map(|subscription| Box::new(subscription) as Box<dyn ClientEphemeralSubscription>)
			.collect())
	}

	async fn ephemeral_unsubscribe(&self, ephemeral_subscription_ids: &[&str]) -> Result<(), ValueError> {
		WsClient::ephemeral_unsubscribe(self, ephemeral_subscription_ids).await
	}
}
