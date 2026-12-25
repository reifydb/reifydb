// SPDX-License-Identifier: Apache-2.0
// Copyright (c) 2026 ReifyDB


#[derive(Clone, PartialEq, ::prost::Message)]
pub struct AdminRequest {
    #[prost(string, tag = "1")]
    pub rql: ::prost::alloc::string::String,
    #[prost(message, optional, tag = "2")]
    pub params: ::core::option::Option<Params>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct AdminResponse {
    #[prost(bytes = "vec", tag = "1")]
    pub rbcf: ::prost::alloc::vec::Vec<u8>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct CommandRequest {
    #[prost(string, tag = "1")]
    pub rql: ::prost::alloc::string::String,
    #[prost(message, optional, tag = "2")]
    pub params: ::core::option::Option<Params>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct CommandResponse {
    #[prost(bytes = "vec", tag = "1")]
    pub rbcf: ::prost::alloc::vec::Vec<u8>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct QueryRequest {
    #[prost(string, tag = "1")]
    pub rql: ::prost::alloc::string::String,
    #[prost(message, optional, tag = "2")]
    pub params: ::core::option::Option<Params>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct QueryResponse {
    #[prost(bytes = "vec", tag = "1")]
    pub rbcf: ::prost::alloc::vec::Vec<u8>,
}

#[derive(Clone, PartialEq, ::prost::Message)]
pub struct OperationRequest {
    #[prost(string, tag = "1")]
    pub name: ::prost::alloc::string::String,
    #[prost(message, optional, tag = "2")]
    pub params: ::core::option::Option<Params>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct OperationResponse {
    #[prost(bytes = "vec", tag = "1")]
    pub rbcf: ::prost::alloc::vec::Vec<u8>,
}


#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct QueueClaimRequest {
    #[prost(string, tag = "1")]
    pub queue: ::prost::alloc::string::String,
    #[prost(string, tag = "2")]
    pub worker: ::prost::alloc::string::String,
    #[prost(uint32, optional, tag = "3")]
    pub max_n: ::core::option::Option<u32>,
    #[prost(string, optional, tag = "4")]
    pub lease_ttl: ::core::option::Option<::prost::alloc::string::String>,
    #[prost(string, optional, tag = "5")]
    pub wait_for: ::core::option::Option<::prost::alloc::string::String>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct QueueClaimResponse {
    #[prost(bytes = "vec", tag = "1")]
    pub rbcf: ::prost::alloc::vec::Vec<u8>,
}
#[derive(Clone, Copy, PartialEq, Eq, Hash, ::prost::Message)]
pub struct HydrationOptions {
    #[prost(bool, optional, tag = "1")]
    pub enabled: ::core::option::Option<bool>,
    #[prost(uint64, optional, tag = "2")]
    pub max_rows: ::core::option::Option<u64>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct EphemeralSubscribeOptions {
    #[prost(message, optional, tag = "1")]
    pub hydration: ::core::option::Option<HydrationOptions>,
    #[prost(message, optional, tag = "2")]
    pub throttle: ::core::option::Option<TypedValue>,
    #[prost(message, optional, tag = "3")]
    pub linger: ::core::option::Option<TypedValue>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct EphemeralSubscribeItem {
    #[prost(string, tag = "1")]
    pub rql: ::prost::alloc::string::String,
    #[prost(message, optional, tag = "2")]
    pub options: ::core::option::Option<EphemeralSubscribeOptions>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct EphemeralSubscriptionSubscribeRequest {
    #[prost(message, repeated, tag = "1")]
    pub ephemeral_subscriptions: ::prost::alloc::vec::Vec<EphemeralSubscribeItem>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct EphemeralSubscriptionUnsubscribeRequest {
    #[prost(string, repeated, tag = "1")]
    pub ephemeral_subscription_ids: ::prost::alloc::vec::Vec<
        ::prost::alloc::string::String,
    >,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct EphemeralSubscriptionUnsubscribeResponse {
    #[prost(string, repeated, tag = "1")]
    pub ephemeral_subscription_ids: ::prost::alloc::vec::Vec<
        ::prost::alloc::string::String,
    >,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct EphemeralSubscriptionEvent {
    #[prost(oneof = "ephemeral_subscription_event::Event", tags = "1, 2, 3")]
    pub event: ::core::option::Option<ephemeral_subscription_event::Event>,
}

pub mod ephemeral_subscription_event {
    #[derive(Clone, PartialEq, ::prost::Oneof)]
    pub enum Event {
        #[prost(message, tag = "1")]
        EphemeralSubscribed(super::EphemeralSubscribedEvent),
        #[prost(message, tag = "2")]
        Change(super::ChangeEvent),
        #[prost(message, tag = "3")]
        EphemeralSubscriptionClosed(super::EphemeralSubscriptionClosedEvent),
    }
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct EphemeralSubscribedEvent {
    #[prost(message, repeated, tag = "1")]
    pub ephemeral_subscriptions: ::prost::alloc::vec::Vec<EphemeralSubscribedItem>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct EphemeralSubscribedItem {
    #[prost(uint32, tag = "1")]
    pub index: u32,
    #[prost(string, tag = "2")]
    pub ephemeral_subscription_id: ::prost::alloc::string::String,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct ChangeEvent {
    #[prost(message, repeated, tag = "1")]
    pub entries: ::prost::alloc::vec::Vec<ChangeEntry>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct ChangeEntry {
    #[prost(string, tag = "1")]
    pub ephemeral_subscription_id: ::prost::alloc::string::String,
    #[prost(bytes = "vec", tag = "2")]
    pub rbcf: ::prost::alloc::vec::Vec<u8>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct EphemeralSubscriptionClosedEvent {
    #[prost(string, tag = "1")]
    pub ephemeral_subscription_id: ::prost::alloc::string::String,
    #[prost(string, optional, tag = "2")]
    pub reason: ::core::option::Option<::prost::alloc::string::String>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct DurableSubscriptionConsumeRequest {
    #[prost(string, tag = "1")]
    pub subscription: ::prost::alloc::string::String,
    #[prost(string, tag = "2")]
    pub worker: ::prost::alloc::string::String,
    #[prost(uint32, optional, tag = "3")]
    pub batch: ::core::option::Option<u32>,
    #[prost(string, optional, tag = "4")]
    pub lease_ttl: ::core::option::Option<::prost::alloc::string::String>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct DurableSubscriptionEvent {
    #[prost(oneof = "durable_subscription_event::Event", tags = "1, 2, 3")]
    pub event: ::core::option::Option<durable_subscription_event::Event>,
}

pub mod durable_subscription_event {
    #[derive(Clone, PartialEq, Eq, Hash, ::prost::Oneof)]
    pub enum Event {
        #[prost(message, tag = "1")]
        DurableSubscriptionConsuming(super::DurableSubscriptionConsumingEvent),
        #[prost(message, tag = "2")]
        DurableSubscriptionRecords(super::DurableSubscriptionRecordsEvent),
        #[prost(message, tag = "3")]
        DurableSubscriptionClosed(super::DurableSubscriptionClosedEvent),
    }
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct DurableSubscriptionConsumingEvent {
    #[prost(string, tag = "1")]
    pub connection_id: ::prost::alloc::string::String,
    #[prost(string, tag = "2")]
    pub consumer_id: ::prost::alloc::string::String,
    #[prost(string, tag = "3")]
    pub subscription: ::prost::alloc::string::String,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct DurableSubscriptionRecordsEvent {
    #[prost(string, tag = "1")]
    pub consumer_id: ::prost::alloc::string::String,
    #[prost(bytes = "vec", tag = "2")]
    pub rbcf: ::prost::alloc::vec::Vec<u8>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct DurableSubscriptionClosedEvent {
    #[prost(string, tag = "1")]
    pub consumer_id: ::prost::alloc::string::String,
    #[prost(string, optional, tag = "2")]
    pub reason: ::core::option::Option<::prost::alloc::string::String>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct DurableSubscriptionAcknowledgeRequest {
    #[prost(string, tag = "1")]
    pub connection_id: ::prost::alloc::string::String,
    #[prost(string, tag = "2")]
    pub consumer_id: ::prost::alloc::string::String,
    #[prost(string, repeated, tag = "3")]
    pub accept: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
    #[prost(string, repeated, tag = "4")]
    pub release: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
    #[prost(string, repeated, tag = "5")]
    pub reject: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct DurableSubscriptionAcknowledgeResponse {
    #[prost(string, tag = "1")]
    pub consumer_id: ::prost::alloc::string::String,
    #[prost(string, repeated, tag = "2")]
    pub stale: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct DurableSubscriptionExtendRequest {
    #[prost(string, tag = "1")]
    pub connection_id: ::prost::alloc::string::String,
    #[prost(string, tag = "2")]
    pub consumer_id: ::prost::alloc::string::String,
    #[prost(string, repeated, tag = "3")]
    pub tokens: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
    #[prost(string, tag = "4")]
    pub by: ::prost::alloc::string::String,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct DurableSubscriptionExtendResponse {
    #[prost(string, tag = "1")]
    pub consumer_id: ::prost::alloc::string::String,
    #[prost(string, repeated, tag = "2")]
    pub stale: ::prost::alloc::vec::Vec<::prost::alloc::string::String>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct DurableSubscriptionCancelRequest {
    #[prost(string, tag = "1")]
    pub connection_id: ::prost::alloc::string::String,
    #[prost(string, tag = "2")]
    pub consumer_id: ::prost::alloc::string::String,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct DurableSubscriptionCancelResponse {
    #[prost(string, tag = "1")]
    pub consumer_id: ::prost::alloc::string::String,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct AuthenticateRequest {
    #[prost(string, tag = "1")]
    pub method: ::prost::alloc::string::String,
    #[prost(map = "string, string", tag = "2")]
    pub credentials: ::std::collections::HashMap<
        ::prost::alloc::string::String,
        ::prost::alloc::string::String,
    >,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct AuthenticateResponse {
    #[prost(string, tag = "1")]
    pub status: ::prost::alloc::string::String,
    #[prost(string, tag = "2")]
    pub token: ::prost::alloc::string::String,
    #[prost(string, tag = "3")]
    pub identity: ::prost::alloc::string::String,
    #[prost(string, tag = "4")]
    pub reason: ::prost::alloc::string::String,
}
#[derive(Clone, Copy, PartialEq, Eq, Hash, ::prost::Message)]
pub struct LogoutRequest {}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct LogoutResponse {
    #[prost(string, tag = "1")]
    pub status: ::prost::alloc::string::String,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct Params {
    #[prost(oneof = "params::Params", tags = "1, 2")]
    pub params: ::core::option::Option<params::Params>,
}

pub mod params {
    #[derive(Clone, PartialEq, ::prost::Oneof)]
    pub enum Params {
        #[prost(message, tag = "1")]
        Ordinal(super::OrdinalParams),
        #[prost(message, tag = "2")]
        Named(super::NamedParams),
    }
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct OrdinalParams {
    #[prost(message, repeated, tag = "1")]
    pub values: ::prost::alloc::vec::Vec<TypedValue>,
}
#[derive(Clone, PartialEq, ::prost::Message)]
pub struct NamedParams {
    #[prost(map = "string, message", tag = "1")]
    pub values: ::std::collections::HashMap<::prost::alloc::string::String, TypedValue>,
}
#[derive(Clone, PartialEq, Eq, Hash, ::prost::Message)]
pub struct TypedValue {
    #[prost(bytes = "vec", tag = "1")]
    pub encoded: ::prost::alloc::vec::Vec<u8>,
}

pub mod reify_db_client {
    #![allow(
        unused_variables,
        dead_code,
        missing_docs,
        clippy::wildcard_imports,
        clippy::let_unit_value,
    )]
    use tonic::codegen::*;
    use tonic::codegen::http::Uri;
    #[derive(Debug, Clone)]
    pub struct ReifyDbClient<T> {
        inner: tonic::client::Grpc<T>,
    }
    impl ReifyDbClient<tonic::transport::Channel> {

        pub async fn connect<D>(dst: D) -> Result<Self, tonic::transport::Error>
        where
            D: TryInto<tonic::transport::Endpoint>,
            D::Error: Into<StdError>,
        {
            let conn = tonic::transport::Endpoint::new(dst)?.connect().await?;
            Ok(Self::new(conn))
        }
    }
    impl<T> ReifyDbClient<T>
    where
        T: tonic::client::GrpcService<tonic::body::Body>,
        T::Error: Into<StdError>,
        T::ResponseBody: Body<Data = Bytes> + std::marker::Send + 'static,
        <T::ResponseBody as Body>::Error: Into<StdError> + std::marker::Send,
    {
        pub fn new(inner: T) -> Self {
            let inner = tonic::client::Grpc::new(inner);
            Self { inner }
        }
        pub fn with_origin(inner: T, origin: Uri) -> Self {
            let inner = tonic::client::Grpc::with_origin(inner, origin);
            Self { inner }
        }
        pub fn with_interceptor<F>(
            inner: T,
            interceptor: F,
        ) -> ReifyDbClient<InterceptedService<T, F>>
        where
            F: tonic::service::Interceptor,
            T::ResponseBody: Default,
            T: tonic::codegen::Service<
                http::Request<tonic::body::Body>,
                Response = http::Response<
                    <T as tonic::client::GrpcService<tonic::body::Body>>::ResponseBody,
                >,
            >,
            <T as tonic::codegen::Service<
                http::Request<tonic::body::Body>,
            >>::Error: Into<StdError> + std::marker::Send + std::marker::Sync,
        {
            ReifyDbClient::new(InterceptedService::new(inner, interceptor))
        }




        #[must_use]
        pub fn send_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.inner = self.inner.send_compressed(encoding);
            self
        }

        #[must_use]
        pub fn accept_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.inner = self.inner.accept_compressed(encoding);
            self
        }



        #[must_use]
        pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
            self.inner = self.inner.max_decoding_message_size(limit);
            self
        }



        #[must_use]
        pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
            self.inner = self.inner.max_encoding_message_size(limit);
            self
        }
        pub async fn admin(
            &mut self,
            request: impl tonic::IntoRequest<super::AdminRequest>,
        ) -> std::result::Result<tonic::Response<super::AdminResponse>, tonic::Status> {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static("/reifydb.v1.ReifyDB/Admin");
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new("reifydb.v1.ReifyDB", "Admin"));
            self.inner.unary(req, path, codec).await
        }
        pub async fn command(
            &mut self,
            request: impl tonic::IntoRequest<super::CommandRequest>,
        ) -> std::result::Result<
            tonic::Response<super::CommandResponse>,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/reifydb.v1.ReifyDB/Command",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("reifydb.v1.ReifyDB", "Command"));
            self.inner.unary(req, path, codec).await
        }
        pub async fn query(
            &mut self,
            request: impl tonic::IntoRequest<super::QueryRequest>,
        ) -> std::result::Result<tonic::Response<super::QueryResponse>, tonic::Status> {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static("/reifydb.v1.ReifyDB/Query");
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new("reifydb.v1.ReifyDB", "Query"));
            self.inner.unary(req, path, codec).await
        }
        pub async fn ephemeral_subscription_subscribe(
            &mut self,
            request: impl tonic::IntoRequest<
                super::EphemeralSubscriptionSubscribeRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<tonic::codec::Streaming<super::EphemeralSubscriptionEvent>>,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/reifydb.v1.ReifyDB/EphemeralSubscriptionSubscribe",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "reifydb.v1.ReifyDB",
                        "EphemeralSubscriptionSubscribe",
                    ),
                );
            self.inner.server_streaming(req, path, codec).await
        }
        pub async fn ephemeral_subscription_unsubscribe(
            &mut self,
            request: impl tonic::IntoRequest<
                super::EphemeralSubscriptionUnsubscribeRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<super::EphemeralSubscriptionUnsubscribeResponse>,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/reifydb.v1.ReifyDB/EphemeralSubscriptionUnsubscribe",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "reifydb.v1.ReifyDB",
                        "EphemeralSubscriptionUnsubscribe",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn authenticate(
            &mut self,
            request: impl tonic::IntoRequest<super::AuthenticateRequest>,
        ) -> std::result::Result<
            tonic::Response<super::AuthenticateResponse>,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/reifydb.v1.ReifyDB/Authenticate",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("reifydb.v1.ReifyDB", "Authenticate"));
            self.inner.unary(req, path, codec).await
        }
        pub async fn logout(
            &mut self,
            request: impl tonic::IntoRequest<super::LogoutRequest>,
        ) -> std::result::Result<tonic::Response<super::LogoutResponse>, tonic::Status> {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/reifydb.v1.ReifyDB/Logout",
            );
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new("reifydb.v1.ReifyDB", "Logout"));
            self.inner.unary(req, path, codec).await
        }
        pub async fn call(
            &mut self,
            request: impl tonic::IntoRequest<super::OperationRequest>,
        ) -> std::result::Result<
            tonic::Response<super::OperationResponse>,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static("/reifydb.v1.ReifyDB/Call");
            let mut req = request.into_request();
            req.extensions_mut().insert(GrpcMethod::new("reifydb.v1.ReifyDB", "Call"));
            self.inner.unary(req, path, codec).await
        }
        pub async fn queue_claim(
            &mut self,
            request: impl tonic::IntoRequest<super::QueueClaimRequest>,
        ) -> std::result::Result<
            tonic::Response<super::QueueClaimResponse>,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/reifydb.v1.ReifyDB/QueueClaim",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(GrpcMethod::new("reifydb.v1.ReifyDB", "QueueClaim"));
            self.inner.unary(req, path, codec).await
        }
        pub async fn durable_subscription_consume(
            &mut self,
            request: impl tonic::IntoRequest<super::DurableSubscriptionConsumeRequest>,
        ) -> std::result::Result<
            tonic::Response<tonic::codec::Streaming<super::DurableSubscriptionEvent>>,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/reifydb.v1.ReifyDB/DurableSubscriptionConsume",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new("reifydb.v1.ReifyDB", "DurableSubscriptionConsume"),
                );
            self.inner.server_streaming(req, path, codec).await
        }
        pub async fn durable_subscription_acknowledge(
            &mut self,
            request: impl tonic::IntoRequest<
                super::DurableSubscriptionAcknowledgeRequest,
            >,
        ) -> std::result::Result<
            tonic::Response<super::DurableSubscriptionAcknowledgeResponse>,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/reifydb.v1.ReifyDB/DurableSubscriptionAcknowledge",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new(
                        "reifydb.v1.ReifyDB",
                        "DurableSubscriptionAcknowledge",
                    ),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn durable_subscription_extend(
            &mut self,
            request: impl tonic::IntoRequest<super::DurableSubscriptionExtendRequest>,
        ) -> std::result::Result<
            tonic::Response<super::DurableSubscriptionExtendResponse>,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/reifydb.v1.ReifyDB/DurableSubscriptionExtend",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new("reifydb.v1.ReifyDB", "DurableSubscriptionExtend"),
                );
            self.inner.unary(req, path, codec).await
        }
        pub async fn durable_subscription_cancel(
            &mut self,
            request: impl tonic::IntoRequest<super::DurableSubscriptionCancelRequest>,
        ) -> std::result::Result<
            tonic::Response<super::DurableSubscriptionCancelResponse>,
            tonic::Status,
        > {
            self.inner
                .ready()
                .await
                .map_err(|e| {
                    tonic::Status::unknown(
                        format!("Service was not ready: {}", e.into()),
                    )
                })?;
            let codec = tonic_prost::ProstCodec::default();
            let path = http::uri::PathAndQuery::from_static(
                "/reifydb.v1.ReifyDB/DurableSubscriptionCancel",
            );
            let mut req = request.into_request();
            req.extensions_mut()
                .insert(
                    GrpcMethod::new("reifydb.v1.ReifyDB", "DurableSubscriptionCancel"),
                );
            self.inner.unary(req, path, codec).await
        }
    }
}

pub mod reify_db_server {
    #![allow(
        unused_variables,
        dead_code,
        missing_docs,
        clippy::wildcard_imports,
        clippy::let_unit_value,
    )]
    use tonic::codegen::*;

    #[async_trait]
    pub trait ReifyDb: std::marker::Send + std::marker::Sync + 'static {
        async fn admin(
            &self,
            request: tonic::Request<super::AdminRequest>,
        ) -> std::result::Result<tonic::Response<super::AdminResponse>, tonic::Status>;
        async fn command(
            &self,
            request: tonic::Request<super::CommandRequest>,
        ) -> std::result::Result<tonic::Response<super::CommandResponse>, tonic::Status>;
        async fn query(
            &self,
            request: tonic::Request<super::QueryRequest>,
        ) -> std::result::Result<tonic::Response<super::QueryResponse>, tonic::Status>;

        type EphemeralSubscriptionSubscribeStream: tonic::codegen::tokio_stream::Stream<
                Item = std::result::Result<
                    super::EphemeralSubscriptionEvent,
                    tonic::Status,
                >,
            >
            + std::marker::Send
            + 'static;
        async fn ephemeral_subscription_subscribe(
            &self,
            request: tonic::Request<super::EphemeralSubscriptionSubscribeRequest>,
        ) -> std::result::Result<
            tonic::Response<Self::EphemeralSubscriptionSubscribeStream>,
            tonic::Status,
        >;
        async fn ephemeral_subscription_unsubscribe(
            &self,
            request: tonic::Request<super::EphemeralSubscriptionUnsubscribeRequest>,
        ) -> std::result::Result<
            tonic::Response<super::EphemeralSubscriptionUnsubscribeResponse>,
            tonic::Status,
        >;
        async fn authenticate(
            &self,
            request: tonic::Request<super::AuthenticateRequest>,
        ) -> std::result::Result<
            tonic::Response<super::AuthenticateResponse>,
            tonic::Status,
        >;
        async fn logout(
            &self,
            request: tonic::Request<super::LogoutRequest>,
        ) -> std::result::Result<tonic::Response<super::LogoutResponse>, tonic::Status>;
        async fn call(
            &self,
            request: tonic::Request<super::OperationRequest>,
        ) -> std::result::Result<
            tonic::Response<super::OperationResponse>,
            tonic::Status,
        >;
        async fn queue_claim(
            &self,
            request: tonic::Request<super::QueueClaimRequest>,
        ) -> std::result::Result<
            tonic::Response<super::QueueClaimResponse>,
            tonic::Status,
        >;

        type DurableSubscriptionConsumeStream: tonic::codegen::tokio_stream::Stream<
                Item = std::result::Result<
                    super::DurableSubscriptionEvent,
                    tonic::Status,
                >,
            >
            + std::marker::Send
            + 'static;
        async fn durable_subscription_consume(
            &self,
            request: tonic::Request<super::DurableSubscriptionConsumeRequest>,
        ) -> std::result::Result<
            tonic::Response<Self::DurableSubscriptionConsumeStream>,
            tonic::Status,
        >;
        async fn durable_subscription_acknowledge(
            &self,
            request: tonic::Request<super::DurableSubscriptionAcknowledgeRequest>,
        ) -> std::result::Result<
            tonic::Response<super::DurableSubscriptionAcknowledgeResponse>,
            tonic::Status,
        >;
        async fn durable_subscription_extend(
            &self,
            request: tonic::Request<super::DurableSubscriptionExtendRequest>,
        ) -> std::result::Result<
            tonic::Response<super::DurableSubscriptionExtendResponse>,
            tonic::Status,
        >;
        async fn durable_subscription_cancel(
            &self,
            request: tonic::Request<super::DurableSubscriptionCancelRequest>,
        ) -> std::result::Result<
            tonic::Response<super::DurableSubscriptionCancelResponse>,
            tonic::Status,
        >;
    }
    #[derive(Debug)]
    pub struct ReifyDbServer<T> {
        inner: Arc<T>,
        accept_compression_encodings: EnabledCompressionEncodings,
        send_compression_encodings: EnabledCompressionEncodings,
        max_decoding_message_size: Option<usize>,
        max_encoding_message_size: Option<usize>,
    }
    impl<T> ReifyDbServer<T> {
        pub fn new(inner: T) -> Self {
            Self::from_arc(Arc::new(inner))
        }
        pub fn from_arc(inner: Arc<T>) -> Self {
            Self {
                inner,
                accept_compression_encodings: Default::default(),
                send_compression_encodings: Default::default(),
                max_decoding_message_size: None,
                max_encoding_message_size: None,
            }
        }
        pub fn with_interceptor<F>(
            inner: T,
            interceptor: F,
        ) -> InterceptedService<Self, F>
        where
            F: tonic::service::Interceptor,
        {
            InterceptedService::new(Self::new(inner), interceptor)
        }

        #[must_use]
        pub fn accept_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.accept_compression_encodings.enable(encoding);
            self
        }

        #[must_use]
        pub fn send_compressed(mut self, encoding: CompressionEncoding) -> Self {
            self.send_compression_encodings.enable(encoding);
            self
        }



        #[must_use]
        pub fn max_decoding_message_size(mut self, limit: usize) -> Self {
            self.max_decoding_message_size = Some(limit);
            self
        }



        #[must_use]
        pub fn max_encoding_message_size(mut self, limit: usize) -> Self {
            self.max_encoding_message_size = Some(limit);
            self
        }
    }
    impl<T, B> tonic::codegen::Service<http::Request<B>> for ReifyDbServer<T>
    where
        T: ReifyDb,
        B: Body + std::marker::Send + 'static,
        B::Error: Into<StdError> + std::marker::Send + 'static,
    {
        type Response = http::Response<tonic::body::Body>;
        type Error = std::convert::Infallible;
        type Future = BoxFuture<Self::Response, Self::Error>;
        fn poll_ready(
            &mut self,
            _cx: &mut Context<'_>,
        ) -> Poll<std::result::Result<(), Self::Error>> {
            Poll::Ready(Ok(()))
        }
        fn call(&mut self, req: http::Request<B>) -> Self::Future {
            match req.uri().path() {
                "/reifydb.v1.ReifyDB/Admin" => {
                    #[allow(non_camel_case_types)]
                    struct AdminSvc<T: ReifyDb>(pub Arc<T>);
                    impl<T: ReifyDb> tonic::server::UnaryService<super::AdminRequest>
                    for AdminSvc<T> {
                        type Response = super::AdminResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<super::AdminRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::admin(&inner, request).await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = AdminSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/Command" => {
                    #[allow(non_camel_case_types)]
                    struct CommandSvc<T: ReifyDb>(pub Arc<T>);
                    impl<T: ReifyDb> tonic::server::UnaryService<super::CommandRequest>
                    for CommandSvc<T> {
                        type Response = super::CommandResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<super::CommandRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::command(&inner, request).await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = CommandSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/Query" => {
                    #[allow(non_camel_case_types)]
                    struct QuerySvc<T: ReifyDb>(pub Arc<T>);
                    impl<T: ReifyDb> tonic::server::UnaryService<super::QueryRequest>
                    for QuerySvc<T> {
                        type Response = super::QueryResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<super::QueryRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::query(&inner, request).await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = QuerySvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/EphemeralSubscriptionSubscribe" => {
                    #[allow(non_camel_case_types)]
                    struct EphemeralSubscriptionSubscribeSvc<T: ReifyDb>(pub Arc<T>);
                    impl<
                        T: ReifyDb,
                    > tonic::server::ServerStreamingService<
                        super::EphemeralSubscriptionSubscribeRequest,
                    > for EphemeralSubscriptionSubscribeSvc<T> {
                        type Response = super::EphemeralSubscriptionEvent;
                        type ResponseStream = T::EphemeralSubscriptionSubscribeStream;
                        type Future = BoxFuture<
                            tonic::Response<Self::ResponseStream>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                super::EphemeralSubscriptionSubscribeRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::ephemeral_subscription_subscribe(
                                        &inner,
                                        request,
                                    )
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = EphemeralSubscriptionSubscribeSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.server_streaming(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/EphemeralSubscriptionUnsubscribe" => {
                    #[allow(non_camel_case_types)]
                    struct EphemeralSubscriptionUnsubscribeSvc<T: ReifyDb>(pub Arc<T>);
                    impl<
                        T: ReifyDb,
                    > tonic::server::UnaryService<
                        super::EphemeralSubscriptionUnsubscribeRequest,
                    > for EphemeralSubscriptionUnsubscribeSvc<T> {
                        type Response = super::EphemeralSubscriptionUnsubscribeResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                super::EphemeralSubscriptionUnsubscribeRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::ephemeral_subscription_unsubscribe(
                                        &inner,
                                        request,
                                    )
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = EphemeralSubscriptionUnsubscribeSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/Authenticate" => {
                    #[allow(non_camel_case_types)]
                    struct AuthenticateSvc<T: ReifyDb>(pub Arc<T>);
                    impl<
                        T: ReifyDb,
                    > tonic::server::UnaryService<super::AuthenticateRequest>
                    for AuthenticateSvc<T> {
                        type Response = super::AuthenticateResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<super::AuthenticateRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::authenticate(&inner, request).await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = AuthenticateSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/Logout" => {
                    #[allow(non_camel_case_types)]
                    struct LogoutSvc<T: ReifyDb>(pub Arc<T>);
                    impl<T: ReifyDb> tonic::server::UnaryService<super::LogoutRequest>
                    for LogoutSvc<T> {
                        type Response = super::LogoutResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<super::LogoutRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::logout(&inner, request).await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = LogoutSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/Call" => {
                    #[allow(non_camel_case_types)]
                    struct CallSvc<T: ReifyDb>(pub Arc<T>);
                    impl<T: ReifyDb> tonic::server::UnaryService<super::OperationRequest>
                    for CallSvc<T> {
                        type Response = super::OperationResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<super::OperationRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::call(&inner, request).await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = CallSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/QueueClaim" => {
                    #[allow(non_camel_case_types)]
                    struct QueueClaimSvc<T: ReifyDb>(pub Arc<T>);
                    impl<
                        T: ReifyDb,
                    > tonic::server::UnaryService<super::QueueClaimRequest>
                    for QueueClaimSvc<T> {
                        type Response = super::QueueClaimResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<super::QueueClaimRequest>,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::queue_claim(&inner, request).await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = QueueClaimSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/DurableSubscriptionConsume" => {
                    #[allow(non_camel_case_types)]
                    struct DurableSubscriptionConsumeSvc<T: ReifyDb>(pub Arc<T>);
                    impl<
                        T: ReifyDb,
                    > tonic::server::ServerStreamingService<
                        super::DurableSubscriptionConsumeRequest,
                    > for DurableSubscriptionConsumeSvc<T> {
                        type Response = super::DurableSubscriptionEvent;
                        type ResponseStream = T::DurableSubscriptionConsumeStream;
                        type Future = BoxFuture<
                            tonic::Response<Self::ResponseStream>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                super::DurableSubscriptionConsumeRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::durable_subscription_consume(
                                        &inner,
                                        request,
                                    )
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = DurableSubscriptionConsumeSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.server_streaming(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/DurableSubscriptionAcknowledge" => {
                    #[allow(non_camel_case_types)]
                    struct DurableSubscriptionAcknowledgeSvc<T: ReifyDb>(pub Arc<T>);
                    impl<
                        T: ReifyDb,
                    > tonic::server::UnaryService<
                        super::DurableSubscriptionAcknowledgeRequest,
                    > for DurableSubscriptionAcknowledgeSvc<T> {
                        type Response = super::DurableSubscriptionAcknowledgeResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                super::DurableSubscriptionAcknowledgeRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::durable_subscription_acknowledge(
                                        &inner,
                                        request,
                                    )
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = DurableSubscriptionAcknowledgeSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/DurableSubscriptionExtend" => {
                    #[allow(non_camel_case_types)]
                    struct DurableSubscriptionExtendSvc<T: ReifyDb>(pub Arc<T>);
                    impl<
                        T: ReifyDb,
                    > tonic::server::UnaryService<
                        super::DurableSubscriptionExtendRequest,
                    > for DurableSubscriptionExtendSvc<T> {
                        type Response = super::DurableSubscriptionExtendResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                super::DurableSubscriptionExtendRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::durable_subscription_extend(&inner, request)
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = DurableSubscriptionExtendSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                "/reifydb.v1.ReifyDB/DurableSubscriptionCancel" => {
                    #[allow(non_camel_case_types)]
                    struct DurableSubscriptionCancelSvc<T: ReifyDb>(pub Arc<T>);
                    impl<
                        T: ReifyDb,
                    > tonic::server::UnaryService<
                        super::DurableSubscriptionCancelRequest,
                    > for DurableSubscriptionCancelSvc<T> {
                        type Response = super::DurableSubscriptionCancelResponse;
                        type Future = BoxFuture<
                            tonic::Response<Self::Response>,
                            tonic::Status,
                        >;
                        fn call(
                            &mut self,
                            request: tonic::Request<
                                super::DurableSubscriptionCancelRequest,
                            >,
                        ) -> Self::Future {
                            let inner = Arc::clone(&self.0);
                            let fut = async move {
                                <T as ReifyDb>::durable_subscription_cancel(&inner, request)
                                    .await
                            };
                            Box::pin(fut)
                        }
                    }
                    let accept_compression_encodings = self.accept_compression_encodings;
                    let send_compression_encodings = self.send_compression_encodings;
                    let max_decoding_message_size = self.max_decoding_message_size;
                    let max_encoding_message_size = self.max_encoding_message_size;
                    let inner = self.inner.clone();
                    let fut = async move {
                        let method = DurableSubscriptionCancelSvc(inner);
                        let codec = tonic_prost::ProstCodec::default();
                        let mut grpc = tonic::server::Grpc::new(codec)
                            .apply_compression_config(
                                accept_compression_encodings,
                                send_compression_encodings,
                            )
                            .apply_max_message_size_config(
                                max_decoding_message_size,
                                max_encoding_message_size,
                            );
                        let res = grpc.unary(method, req).await;
                        Ok(res)
                    };
                    Box::pin(fut)
                }
                _ => {
                    Box::pin(async move {
                        let mut response = http::Response::new(
                            tonic::body::Body::default(),
                        );
                        let headers = response.headers_mut();
                        headers
                            .insert(
                                tonic::Status::GRPC_STATUS,
                                (tonic::Code::Unimplemented as i32).into(),
                            );
                        headers
                            .insert(
                                http::header::CONTENT_TYPE,
                                tonic::metadata::GRPC_CONTENT_TYPE,
                            );
                        Ok(response)
                    })
                }
            }
        }
    }
    impl<T> Clone for ReifyDbServer<T> {
        fn clone(&self) -> Self {
            let inner = self.inner.clone();
            Self {
                inner,
                accept_compression_encodings: self.accept_compression_encodings,
                send_compression_encodings: self.send_compression_encodings,
                max_decoding_message_size: self.max_decoding_message_size,
                max_encoding_message_size: self.max_encoding_message_size,
            }
        }
    }

    pub const SERVICE_NAME: &str = "reifydb.v1.ReifyDB";
    impl<T> tonic::server::NamedService for ReifyDbServer<T> {
        const NAME: &'static str = SERVICE_NAME;
    }
}
