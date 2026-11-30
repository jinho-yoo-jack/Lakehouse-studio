//! The released generated 4.2 transport, without ambient credential discovery.
//!
//! The facade/core builders consult SPARK_CONNECT_AUTHENTICATE_TOKEN and hide
//! write retries. This tiny adapter deliberately uses neither behavior. All RPCs
//! are single attempts, with bounded calls provided by the owning Spark adapter.
use proto::spark_connect_service_client::SparkConnectServiceClient;
use spark_connect_proto as proto;
use std::time::Duration;
use tonic::{
    transport::{Channel, Endpoint},
    Streaming,
};

pub(crate) struct SingleShotClient {
    client: SparkConnectServiceClient<Channel>,
    session_id: String,
}
impl SingleShotClient {
    pub(crate) fn new(endpoint: &str) -> Result<Self, String> {
        // ChannelBuilder::parse/endpoint are pure; never call token/user_agent.
        let parsed = spark_connect_core::channel::ChannelBuilder::parse(endpoint)
            .map_err(|e| e.to_string())?;
        let channel = Endpoint::from_shared(format!("http://{}", parsed.endpoint()))
            .map_err(|e| e.to_string())?
            .connect_timeout(Duration::from_secs(5))
            .connect_lazy();
        Ok(Self {
            client: SparkConnectServiceClient::new(channel)
                .max_decoding_message_size(16 * 1024 * 1024)
                .max_encoding_message_size(16 * 1024 * 1024),
            session_id: uuid::Uuid::new_v4().to_string(),
        })
    }
    pub(crate) fn session_id(&self) -> &str {
        &self.session_id
    }
    async fn config(&self, op: proto::config_request::operation::OpType) -> Result<(), String> {
        let request = proto::ConfigRequest {
            session_id: self.session_id.clone(),
            user_context: Some(proto::UserContext::default()),
            operation: Some(proto::config_request::Operation { op_type: Some(op) }),
            ..Default::default()
        };
        self.client
            .clone()
            .config(request)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
    pub(crate) async fn get_configs(&self, keys: &[&str]) -> Result<(), String> {
        self.config(proto::config_request::operation::OpType::Get(
            proto::config_request::Get {
                keys: keys.iter().map(|k| k.to_string()).collect(),
            },
        ))
        .await
    }
    pub(crate) async fn set_config(&self, key: &str, value: &str) -> Result<(), String> {
        self.config(proto::config_request::operation::OpType::Set(
            proto::config_request::Set {
                pairs: vec![proto::KeyValue {
                    key: key.into(),
                    value: Some(value.into()),
                }],
                ..Default::default()
            },
        ))
        .await
    }
    pub(crate) async fn execute_plan(
        &self,
        request: proto::ExecutePlanRequest,
    ) -> Result<Streaming<proto::ExecutePlanResponse>, String> {
        self.client
            .clone()
            .execute_plan(request)
            .await
            .map(tonic::Response::into_inner)
            .map_err(|e| e.to_string())
    }
    pub(crate) async fn release_session(&self) -> Result<(), String> {
        let request = proto::ReleaseSessionRequest {
            session_id: self.session_id.clone(),
            user_context: Some(proto::UserContext::default()),
            ..Default::default()
        };
        self.client
            .clone()
            .release_session(request)
            .await
            .map(|_| ())
            .map_err(|e| e.to_string())
    }
}
