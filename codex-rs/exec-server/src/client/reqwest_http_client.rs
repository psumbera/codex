//! `reqwest`-backed `HttpClient` implementation.
//!
//! This code runs wherever the real network request should originate:
//! - in a local environment, that means the orchestrator process
//! - in a remote environment, that means the remote runtime after the
//!   orchestrator has forwarded `http/request` over JSON-RPC

use std::net::IpAddr;
use std::time::Duration;

use codex_app_server_protocol::JSONRPCErrorError;
use codex_client::build_reqwest_client_with_custom_ca;
use futures::FutureExt;
use futures::StreamExt;
use futures::future::BoxFuture;
use reqwest::Method;
use reqwest::Url;
use reqwest::header::HeaderMap;
use reqwest::header::HeaderName;
use reqwest::header::HeaderValue;

use super::HttpResponseBodyStream;
use super::response_body_stream::send_body_delta;
use crate::HttpClient;
use crate::client::ExecServerError;
use crate::protocol::HttpHeader;
use crate::protocol::HttpRequestBodyDeltaNotification;
use crate::protocol::HttpRequestParams;
use crate::protocol::HttpRequestResponse;
use crate::rpc::RpcNotificationSender;
use crate::rpc::internal_error;
use crate::rpc::invalid_params;

/// `HttpClient` implementation that performs the actual HTTP request with
/// `reqwest`.
#[derive(Clone, Default)]
pub struct ReqwestHttpClient;

/// Streaming response state held between the initial HTTP response and
/// downstream body-delta forwarding.
pub(crate) struct PendingReqwestHttpBodyStream {
    pub(crate) request_id: String,
    pub(crate) response: reqwest::Response,
}

/// Validates `http/request` parameters and runs the actual `reqwest` call used
/// by the exec-server route and the local [`HttpClient`] backend.
pub(crate) struct ReqwestHttpRequestRunner {
    timeout_ms: Option<u64>,
}

impl ReqwestHttpClient {
    fn build_client(
        timeout_ms: Option<u64>,
        url: &Url,
    ) -> Result<reqwest::Client, ExecServerError> {
        let mut builder = match timeout_ms {
            None => reqwest::Client::builder(),
            Some(timeout_ms) => {
                reqwest::Client::builder().timeout(Duration::from_millis(timeout_ms))
            }
        };
        if request_matches_no_proxy(url) {
            builder = builder.no_proxy();
        }
        build_reqwest_client_with_custom_ca(builder)
            .map_err(|error| ExecServerError::HttpRequest(error.to_string()))
    }
}

impl HttpClient for ReqwestHttpClient {
    fn http_request(
        &self,
        params: HttpRequestParams,
    ) -> BoxFuture<'_, Result<HttpRequestResponse, ExecServerError>> {
        async move {
            let runner = ReqwestHttpRequestRunner::new(params.timeout_ms);
            let (response, _) = runner
                .run(HttpRequestParams {
                    stream_response: false,
                    ..params
                })
                .await
                .map_err(|error| ExecServerError::HttpRequest(error.message))?;
            Ok(response)
        }
        .boxed()
    }

    fn http_request_stream(
        &self,
        params: HttpRequestParams,
    ) -> BoxFuture<'_, Result<(HttpRequestResponse, HttpResponseBodyStream), ExecServerError>> {
        async move {
            let runner = ReqwestHttpRequestRunner::new(params.timeout_ms);
            let (response, pending_stream) = runner
                .run(HttpRequestParams {
                    stream_response: true,
                    ..params
                })
                .await
                .map_err(|error| ExecServerError::HttpRequest(error.message))?;
            let pending_stream = pending_stream.ok_or_else(|| {
                ExecServerError::Protocol(
                    "http request stream did not return a response body stream".to_string(),
                )
            })?;
            Ok((
                response,
                HttpResponseBodyStream::local(pending_stream.response),
            ))
        }
        .boxed()
    }
}

impl ReqwestHttpRequestRunner {
    pub(crate) fn new(timeout_ms: Option<u64>) -> Self {
        Self { timeout_ms }
    }

    pub(crate) async fn run(
        &self,
        params: HttpRequestParams,
    ) -> Result<(HttpRequestResponse, Option<PendingReqwestHttpBodyStream>), JSONRPCErrorError>
    {
        let method = Method::from_bytes(params.method.as_bytes())
            .map_err(|error| invalid_params(format!("http/request method is invalid: {error}")))?;
        let url = Url::parse(&params.url)
            .map_err(|error| invalid_params(format!("http/request url is invalid: {error}")))?;
        match url.scheme() {
            "http" | "https" => {}
            scheme => {
                return Err(invalid_params(format!(
                    "http/request only supports http and https URLs, got {scheme}"
                )));
            }
        }

        let headers = Self::build_headers(params.headers)?;
        let client = ReqwestHttpClient::build_client(self.timeout_ms, &url)
            .map_err(|error| internal_error(error.to_string()))?;
        let mut request = client.request(method, url).headers(headers);
        if let Some(body) = params.body {
            request = request.body(body.into_inner());
        }

        let response = request
            .send()
            .await
            .map_err(|error| internal_error(format!("http/request failed: {error}")))?;
        let status = response.status().as_u16();
        let headers = Self::response_headers(response.headers());

        if params.stream_response {
            return Ok((
                HttpRequestResponse {
                    status,
                    headers,
                    body: Vec::new().into(),
                },
                Some(PendingReqwestHttpBodyStream {
                    request_id: params.request_id,
                    response,
                }),
            ));
        }

        let body = response.bytes().await.map_err(|error| {
            internal_error(format!(
                "failed to read http/request response body: {error}"
            ))
        })?;

        Ok((
            HttpRequestResponse {
                status,
                headers,
                body: body.to_vec().into(),
            },
            None,
        ))
    }

    pub(crate) async fn stream_body(
        pending_stream: PendingReqwestHttpBodyStream,
        notifications: RpcNotificationSender,
    ) {
        let PendingReqwestHttpBodyStream {
            request_id,
            response,
        } = pending_stream;
        let mut seq = 1;
        let mut body = response.bytes_stream();
        while let Some(chunk) = body.next().await {
            match chunk {
                Ok(bytes) => {
                    if !send_body_delta(
                        &notifications,
                        HttpRequestBodyDeltaNotification {
                            request_id: request_id.clone(),
                            seq,
                            delta: bytes.to_vec().into(),
                            done: false,
                            error: None,
                        },
                    )
                    .await
                    {
                        return;
                    }
                    seq += 1;
                }
                Err(error) => {
                    let _ = send_body_delta(
                        &notifications,
                        HttpRequestBodyDeltaNotification {
                            request_id,
                            seq,
                            delta: Vec::new().into(),
                            done: true,
                            error: Some(error.to_string()),
                        },
                    )
                    .await;
                    return;
                }
            }
        }

        let _ = send_body_delta(
            &notifications,
            HttpRequestBodyDeltaNotification {
                request_id,
                seq,
                delta: Vec::new().into(),
                done: true,
                error: None,
            },
        )
        .await;
    }

    fn build_headers(headers: Vec<HttpHeader>) -> Result<HeaderMap, JSONRPCErrorError> {
        let mut header_map = HeaderMap::new();
        for header in headers {
            let name = HeaderName::from_bytes(header.name.as_bytes()).map_err(|error| {
                invalid_params(format!("http/request header name is invalid: {error}"))
            })?;
            let value = HeaderValue::from_str(&header.value).map_err(|error| {
                invalid_params(format!(
                    "http/request header value is invalid for {}: {error}",
                    header.name
                ))
            })?;
            header_map.append(name, value);
        }
        Ok(header_map)
    }

    fn response_headers(headers: &HeaderMap) -> Vec<HttpHeader> {
        headers
            .iter()
            .filter_map(|(name, value)| {
                Some(HttpHeader {
                    name: name.as_str().to_string(),
                    value: value.to_str().ok()?.to_string(),
                })
            })
            .collect()
    }
}

fn request_matches_no_proxy(url: &Url) -> bool {
    let Some(no_proxy) = configured_no_proxy() else {
        return false;
    };
    no_proxy_list_matches_url(&no_proxy, url)
}

fn configured_no_proxy() -> Option<String> {
    ["NO_PROXY", "no_proxy"].into_iter().find_map(|key| {
        let value = std::env::var(key).ok()?;
        if value.trim().is_empty() {
            return None;
        }
        Some(value)
    })
}

fn no_proxy_list_matches_url(no_proxy: &str, url: &Url) -> bool {
    let Some(host) = url.host_str() else {
        return false;
    };
    let host = normalize_no_proxy_host(host);
    if host.is_empty() {
        return false;
    }

    let host_ip = host.parse::<IpAddr>().ok();
    let port = url.port_or_known_default();
    no_proxy
        .split(',')
        .any(|entry| no_proxy_entry_matches_url(entry, &host, host_ip, port))
}

fn no_proxy_entry_matches_url(
    entry: &str,
    host: &str,
    host_ip: Option<IpAddr>,
    port: Option<u16>,
) -> bool {
    let entry = entry.trim();
    if entry.is_empty() {
        return false;
    }
    if entry == "*" {
        return true;
    }

    let (entry_host, entry_port) = split_no_proxy_port(entry);
    if entry_port.is_some() && entry_port != port {
        return false;
    }

    let entry_host = normalize_no_proxy_host(entry_host);
    if entry_host.is_empty() {
        return false;
    }

    if let Some((network, prefix)) = parse_no_proxy_cidr(&entry_host) {
        return host_ip.is_some_and(|ip| ip_matches_cidr(ip, network, prefix));
    }

    let entry_host = entry_host.strip_prefix('.').unwrap_or(&entry_host);
    host == entry_host || host.ends_with(&format!(".{entry_host}"))
}

fn normalize_no_proxy_host(host: &str) -> String {
    host.trim()
        .trim_matches(&['[', ']'][..])
        .trim_end_matches('.')
        .to_ascii_lowercase()
}

fn split_no_proxy_port(entry: &str) -> (&str, Option<u16>) {
    if let Some(rest) = entry.strip_prefix('[')
        && let Some((host, rest)) = rest.split_once(']')
    {
        if let Some(port) = rest.strip_prefix(':').and_then(parse_no_proxy_port) {
            return (host, Some(port));
        }
        if rest.is_empty() {
            return (host, None);
        }
    }

    let Some((host, port)) = entry.rsplit_once(':') else {
        return (entry, None);
    };
    if host.contains(':') {
        return (entry, None);
    }
    let Some(port) = parse_no_proxy_port(port) else {
        return (entry, None);
    };
    (host, Some(port))
}

fn parse_no_proxy_port(port: &str) -> Option<u16> {
    if port.is_empty() {
        return None;
    }
    port.parse().ok()
}

fn parse_no_proxy_cidr(entry: &str) -> Option<(IpAddr, u8)> {
    let (network, prefix) = entry.split_once('/')?;
    let network = network.parse::<IpAddr>().ok()?;
    let prefix = prefix.parse::<u8>().ok()?;
    match network {
        IpAddr::V4(_) if prefix <= 32 => Some((network, prefix)),
        IpAddr::V6(_) if prefix <= 128 => Some((network, prefix)),
        _ => None,
    }
}

fn ip_matches_cidr(ip: IpAddr, network: IpAddr, prefix: u8) -> bool {
    match (ip, network) {
        (IpAddr::V4(ip), IpAddr::V4(network)) => {
            let mask = prefix_mask_u32(prefix);
            u32::from(ip) & mask == u32::from(network) & mask
        }
        (IpAddr::V6(ip), IpAddr::V6(network)) => {
            let mask = prefix_mask_u128(prefix);
            u128::from(ip) & mask == u128::from(network) & mask
        }
        _ => false,
    }
}

fn prefix_mask_u32(prefix: u8) -> u32 {
    if prefix == 0 {
        0
    } else {
        u32::MAX << (32 - prefix)
    }
}

fn prefix_mask_u128(prefix: u8) -> u128 {
    if prefix == 0 {
        0
    } else {
        u128::MAX << (128 - prefix)
    }
}

#[cfg(test)]
mod no_proxy_tests {
    use std::error::Error;

    use super::no_proxy_list_matches_url;
    use reqwest::Url;

    #[test]
    fn no_proxy_matches_exact_host() -> Result<(), Box<dyn Error>> {
        let url = Url::parse("https://service.example.com/path")?;

        assert!(no_proxy_list_matches_url("service.example.com", &url));

        Ok(())
    }

    #[test]
    fn no_proxy_matches_parent_domain() -> Result<(), Box<dyn Error>> {
        let url = Url::parse("https://service.example.com/path")?;

        assert!(no_proxy_list_matches_url(".example.com", &url));
        assert!(no_proxy_list_matches_url("example.com", &url));

        Ok(())
    }

    #[test]
    fn no_proxy_rejects_partial_suffix() -> Result<(), Box<dyn Error>> {
        let url = Url::parse("https://notexample.com/path")?;

        assert!(!no_proxy_list_matches_url("example.com", &url));

        Ok(())
    }

    #[test]
    fn no_proxy_respects_optional_port() -> Result<(), Box<dyn Error>> {
        let url = Url::parse("https://service.example.com/path")?;

        assert!(no_proxy_list_matches_url("service.example.com:443", &url));
        assert!(!no_proxy_list_matches_url("service.example.com:8443", &url));

        Ok(())
    }

    #[test]
    fn no_proxy_matches_ipv4_cidr() -> Result<(), Box<dyn Error>> {
        let url = Url::parse("http://10.1.2.3/path")?;

        assert!(no_proxy_list_matches_url("10.0.0.0/8", &url));
        assert!(!no_proxy_list_matches_url("192.168.0.0/16", &url));

        Ok(())
    }

    #[test]
    fn no_proxy_matches_ipv6_cidr() -> Result<(), Box<dyn Error>> {
        let url = Url::parse("http://[fd00::1]/path")?;

        assert!(no_proxy_list_matches_url("fd00::/8", &url));
        assert!(!no_proxy_list_matches_url("2001:db8::/32", &url));

        Ok(())
    }

    #[test]
    fn no_proxy_matches_bracketed_ipv6_with_port() -> Result<(), Box<dyn Error>> {
        let url = Url::parse("http://[fd00::1]:8080/path")?;

        assert!(no_proxy_list_matches_url("[fd00::1]:8080", &url));
        assert!(!no_proxy_list_matches_url("[fd00::1]:8081", &url));

        Ok(())
    }
}
