//! Fixtures with SDK retries use the real S3 client against the same simulated servers.

use std::time::Duration;

use aws_sdk_s3::{
    config::{Credentials, Region, retry::RetryConfig},
    primitives::SdkBody,
};
use aws_smithy_runtime_api::client::{
    http::{HttpConnector, HttpConnectorFuture, SharedHttpConnector, http_client_fn},
    orchestrator::{HttpRequest, HttpResponse},
};
use http_body::Frame;
use http_body_util::StreamBody;

use super::{Rejection, SimulatedBackend};

impl SimulatedBackend {
    pub fn s3_client(&self) -> aws_sdk_s3::Client {
        let connector = SharedHttpConnector::new(self.clone());
        let backoff = Duration::from_millis(self.scenario.sdk_backoff_ms);
        let retry = RetryConfig::standard()
            .with_max_attempts(self.scenario.sdk_attempts)
            .with_initial_backoff(backoff)
            .with_max_backoff(backoff)
            .with_use_static_exponential_base(true);
        let config = aws_sdk_s3::Config::builder()
            .behavior_version(aws_config::BehaviorVersion::latest())
            .credentials_provider(Credentials::new(
                "simulation",
                "simulation",
                None,
                None,
                "simulation",
            ))
            .region(Region::new("us-east-1"))
            .endpoint_url("http://simulation.invalid")
            .force_path_style(true)
            .retry_config(retry)
            .retry_partition(crate::object_store::isolated_retry_partition())
            .http_client(http_client_fn(move |_, _| connector.clone()))
            .build();
        aws_sdk_s3::Client::from_conf(config)
    }
}

impl HttpConnector for SimulatedBackend {
    fn call(&self, request: HttpRequest) -> HttpConnectorFuture {
        let (_, path) = request
            .uri()
            .split_once("/replica-")
            .expect("simulation replica URI");
        let (replica, read) = path.split_once("/read-").expect("simulation read URI");
        let replica = replica.parse().unwrap();
        let read = read.split('?').next().unwrap().parse().unwrap();
        let backend = self.clone();
        HttpConnectorFuture::new(async move {
            let invocation = request
                .headers()
                .get("amz-sdk-invocation-id")
                .expect("SDK invocation ID");
            let (mut client, response) = match backend.send(read, replica, Some(invocation)).await {
                Ok(pair) => pair,
                Err(error) => {
                    let (status, code) = match error {
                        Rejection::ServiceError => (500, "InternalError"),
                        Rejection::Missing => (404, "NoSuchKey"),
                        Rejection::Overloaded => (503, "SlowDown"),
                    };
                    let body = SdkBody::from(format!("<Error><Code>{code}</Code></Error>"));
                    return Ok(HttpResponse::new(status.try_into().unwrap(), body));
                }
            };
            let body_bytes = response.body_bytes;
            let stream = async_stream::try_stream! {
                for chunk in 0..response.chunks {
                    let bytes = client.chunk(&response, chunk).await?;
                    yield Frame::data(backend.payload.slice(..bytes));
                }
                client.finish();
            };
            let body = SdkBody::from_body_1_x::<_, std::io::Error>(StreamBody::new(stream));
            let mut http_response = HttpResponse::new(206.try_into().unwrap(), body);
            http_response.headers_mut().insert(
                "content-range",
                format!("bytes 0-{}/{body_bytes}", body_bytes - 1),
            );
            http_response
                .headers_mut()
                .insert("content-length", body_bytes.to_string());
            Ok(http_response)
        })
    }
}
