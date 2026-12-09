// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB

use reifydb_codec::frame::Frame;
use reifydb_value::{error::ValueError, params::Params};

use crate::{
	AdminResult, ChangePayload, CommandResult, LoginResult, QueryResult, WireFormat,
	client::{ReifyClient, Subscription as ClientSubscription},
	subscription::SubscribeItem,
	ws::client::{WsClient, WsSubscription},
};

#[async_trait::async_trait]
impl ClientSubscription for WsSubscription {
	fn subscription_id(&self) -> &str {
		WsSubscription::subscription_id(self)
	}

	async fn recv(&mut self) -> Option<ChangePayload> {
		WsSubscription::recv(self).await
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

	async fn admin(&self, rql: &str, params: Option<Params>) -> Result<Vec<Frame>, ValueError> {
		WsClient::admin(self, rql, params).await
	}

	async fn admin_with_meta(&self, rql: &str, params: Option<Params>) -> Result<AdminResult, ValueError> {
		WsClient::admin_with_meta(self, rql, params).await
	}

	async fn command(&self, rql: &str, params: Option<Params>) -> Result<Vec<Frame>, ValueError> {
		WsClient::command(self, rql, params).await
	}

	async fn command_with_meta(&self, rql: &str, params: Option<Params>) -> Result<CommandResult, ValueError> {
		WsClient::command_with_meta(self, rql, params).await
	}

	async fn query(&self, rql: &str, params: Option<Params>) -> Result<Vec<Frame>, ValueError> {
		WsClient::query(self, rql, params).await
	}

	async fn query_with_meta(&self, rql: &str, params: Option<Params>) -> Result<QueryResult, ValueError> {
		WsClient::query_with_meta(self, rql, params).await
	}

	async fn call(&self, name: &str, params: Option<Params>) -> Result<Vec<Frame>, ValueError> {
		WsClient::call(self, name, params).await
	}

	async fn call_with_meta(&self, name: &str, params: Option<Params>) -> Result<CommandResult, ValueError> {
		WsClient::call_with_meta(self, name, params).await
	}

	async fn subscribe<'a>(
		&self,
		items: &[SubscribeItem<'a>],
	) -> Result<Vec<Box<dyn ClientSubscription>>, ValueError> {
		Ok(WsClient::subscribe(self, items)
			.await?
			.into_iter()
			.map(|subscription| Box::new(subscription) as Box<dyn ClientSubscription>)
			.collect())
	}

	async fn unsubscribe(&self, subscription_ids: &[&str]) -> Result<(), ValueError> {
		WsClient::unsubscribe(self, subscription_ids).await
	}
}
