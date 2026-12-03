//! The HTTP transport against a scripted backend: request shape, auth, gzip, status handling.
#![cfg(feature = "client")]

mod common;

use common::{Backend, Logs, Reply};
use rustlineage::{Client, Error, HttpTransport, Job, RetryPolicy, RunEvent};
use serde_json::json;
use std::sync::Arc;
use std::time::Duration;
use uuid::Uuid;

fn event() -> RunEvent {
    RunEvent::start(Uuid::now_v7(), Job::new("ns", "job"))
}

fn client(transport: HttpTransport) -> Client {
    Client::builder()
        .transport(transport)
        .retry(RetryPolicy::none())
        .build()
        .unwrap()
}

#[tokio::test]
async fn posts_json_to_the_endpoint_with_the_api_key() {
    let backend = Backend::start(vec![Reply::status(201)]).await;
    let client = Client::builder()
        .url(&backend.url)
        .api_key("k3y")
        .build()
        .unwrap();
    client.emit(event()).await.unwrap();

    let [request] = backend.requests().try_into().unwrap();
    assert_eq!(
        (request.method.as_str(), request.path.as_str()),
        ("POST", "/api/v1/lineage")
    );
    assert_eq!(request.header("authorization"), Some("Bearer k3y"));
    assert_eq!(request.header("content-type"), Some("application/json"));
    assert!(
        request
            .header("user-agent")
            .unwrap()
            .starts_with("rustlineage/")
    );
    let body = request.json();
    assert_eq!(body["eventType"], "START");
    assert_eq!(body["producer"], rustlineage::DEFAULT_PRODUCER);
    assert_eq!(client.stats().sent, 1);
}

#[tokio::test]
async fn endpoint_gzip_and_custom_headers() {
    let backend = Backend::start(vec![Reply::status(200)]).await;
    let http = HttpTransport::builder(format!("{}/base/", backend.url))
        .endpoint("events")
        .gzip()
        .header("X-Tenant", "acme")
        .build()
        .unwrap();
    client(http).emit(event()).await.unwrap();

    let request = &backend.requests()[0];
    assert_eq!(request.path, "/base/events");
    assert_eq!(request.header("content-encoding"), Some("gzip"));
    assert_eq!(request.header("x-tenant"), Some("acme"));
    assert_eq!(request.json()["job"]["name"], "job");
}

#[tokio::test]
async fn a_client_error_is_not_retried_and_carries_a_bounded_escaped_excerpt() {
    let mut body = b"bad event \x1b[31m".to_vec();
    body.extend(std::iter::repeat_n(b'x', 10 * 1024 * 1024));
    let backend = Backend::start(vec![Reply::Status(400, vec![], body)]).await;
    let client = Client::builder().url(&backend.url).build().unwrap();

    let error = client.emit(event()).await.unwrap_err();
    assert_eq!(backend.requests().len(), 1, "400 is not retried");
    let Error::Http {
        status: 400,
        body,
        retryable: false,
        ..
    } = &error
    else {
        panic!("{error:?}")
    };
    assert!(
        body.len() <= 4 * 1024 + 16,
        "excerpt is capped: {} bytes",
        body.len()
    );
    let text = error.to_string();
    assert!(!text.contains('\x1b') && text.contains("\\u{1b}"), "{text}");
}

#[tokio::test]
async fn a_redirect_is_reported_not_followed() {
    let backend = Backend::start(vec![Reply::Status(
        307,
        vec![("location", "http://elsewhere.test/".into())],
        vec![],
    )])
    .await;
    let error = client(HttpTransport::builder(&backend.url).build().unwrap())
        .emit(event())
        .await
        .unwrap_err();
    assert!(
        matches!(error, Error::Http { status: 307, .. }),
        "{error:?}"
    );
}

#[tokio::test]
async fn jwt_token_is_fetched_once_and_reused() {
    let tokens = Backend::start(vec![Reply::json(
        200,
        json!({"token": "jwt-1", "expires_in": 3600}),
    )])
    .await;
    let backend = Backend::start(vec![Reply::status(201)]).await;
    let http = HttpTransport::builder(&backend.url)
        .jwt("k3y", format!("{}/token", tokens.url))
        .build()
        .unwrap();
    let client = client(http);
    client.emit(event()).await.unwrap();
    client.emit(event()).await.unwrap();

    let [exchange] = tokens.requests().try_into().unwrap();
    let form = String::from_utf8(exchange.body).unwrap();
    assert!(
        form.contains("apikey=k3y")
            && form.contains("grant_type=urn%3Aietf%3Aparams%3Aoauth%3Agrant-type%3Ajwt-bearer"),
        "{form}"
    );
    for request in backend.requests() {
        assert_eq!(request.header("authorization"), Some("Bearer jwt-1"));
    }
}

#[tokio::test]
async fn an_expiring_token_is_refreshed() {
    // expires_in below the 120 s refresh buffer: every send fetches a fresh token.
    let tokens = Backend::start(vec![
        Reply::json(200, json!({"access_token": "t1", "expires_in": 60})),
        Reply::json(200, json!({"access_token": "t2", "expires_in": 60})),
    ])
    .await;
    let backend = Backend::start(vec![Reply::status(201)]).await;
    let http = HttpTransport::builder(&backend.url)
        .oauth2("id", "s3cr3t", &tokens.url)
        .build()
        .unwrap();
    let client = client(http);
    client.emit(event()).await.unwrap();
    client.emit(event()).await.unwrap();
    let auth: Vec<_> = backend
        .requests()
        .iter()
        .map(|r| r.header("authorization").unwrap().to_owned())
        .collect();
    assert_eq!(auth, ["Bearer t1", "Bearer t2"]);
    let exchange = &tokens.requests()[0];
    assert!(
        exchange
            .header("authorization")
            .unwrap()
            .starts_with("Basic "),
        "client_secret_basic by default"
    );
    assert!(String::from_utf8_lossy(&exchange.body).contains("grant_type=client_credentials"));
}

#[tokio::test]
async fn a_token_endpoint_echoing_the_secret_does_not_leak_it() {
    let tokens = Backend::start(vec![Reply::Status(
        401,
        vec![],
        b"invalid client secret s3cr3t".to_vec(),
    )])
    .await;
    let backend = Backend::start(vec![Reply::status(201)]).await;
    let http = HttpTransport::builder(&backend.url)
        .oauth2("id", "s3cr3t", &tokens.url)
        .build()
        .unwrap();
    let error = client(http).emit(event()).await.unwrap_err();
    let text = format!("{error} {error:?}");
    assert!(text.contains("401") && !text.contains("s3cr3t"), "{text}");
    assert!(backend.requests().is_empty(), "no event without a token");
}

#[tokio::test]
async fn secrets_stay_out_of_debug_and_errors() {
    let backend = Backend::start(vec![Reply::Status(
        401,
        vec![],
        b"key k3y-s3cr3t rejected".to_vec(),
    )])
    .await;
    let http = HttpTransport::builder(&backend.url)
        .api_key("k3y-s3cr3t")
        .header("X-Token", "h3ader")
        .build()
        .unwrap();
    let debug = format!("{http:?}");
    let client = client(http);
    let error = client.emit(event()).await.unwrap_err();
    let everything = format!("{debug} {client:?} {error} {error:?}");
    assert!(
        !everything.contains("k3y-s3cr3t") && !everything.contains("h3ader"),
        "{everything}"
    );
    let builder = format!(
        "{:?}",
        Client::builder()
            .url("https://user:pw@x.test/?token=t")
            .api_key("k3y-s3cr3t")
    );
    assert!(
        !builder.contains("k3y-s3cr3t") && !builder.contains("pw") && !builder.contains("token=t"),
        "{builder}"
    );
}

#[test]
fn credentials_over_plain_http_warn_unless_loopback() {
    let logs = Logs::capture();
    HttpTransport::builder("http://127.0.0.1:5000")
        .api_key("k")
        .build()
        .unwrap();
    HttpTransport::builder("http://lineage.example.com")
        .build()
        .unwrap();
    assert!(!logs.text().contains("plain HTTP"), "{}", logs.text());
    HttpTransport::builder("http://lineage.example.com")
        .api_key("k")
        .build()
        .unwrap();
    assert!(
        logs.text().contains("plain HTTP") && logs.text().contains("lineage.example.com"),
        "{}",
        logs.text()
    );
}

#[test]
fn bad_urls_are_configuration_errors() {
    for url in ["lineage.example.com", "ftp://x", "http://"] {
        let error = HttpTransport::builder(url).build().unwrap_err();
        assert!(matches!(error, Error::Config { .. }), "{url}: {error:?}");
    }
}

#[tokio::test]
async fn a_request_times_out() {
    let backend = Backend::start(vec![Reply::Hang]).await;
    let http = HttpTransport::builder(&backend.url)
        .timeout(Duration::from_millis(100))
        .build()
        .unwrap();
    let started = std::time::Instant::now();
    let error = client(http).emit(event()).await.unwrap_err();
    assert!(error.is_retryable(), "{error:?}");
    assert!(started.elapsed() < Duration::from_secs(2));
}

/// A private CA and a `localhost` certificate it signed; returns the CA's PEM and an acceptor.
fn private_ca() -> (String, tokio_rustls::TlsAcceptor) {
    use rcgen::{BasicConstraints, CertificateParams, CertifiedIssuer, IsCa, KeyPair};
    use tokio_rustls::rustls::{self, pki_types::PrivateKeyDer};

    let mut ca_params = CertificateParams::new(Vec::<String>::new()).unwrap();
    ca_params.is_ca = IsCa::Ca(BasicConstraints::Unconstrained);
    let ca = CertifiedIssuer::self_signed(ca_params, KeyPair::generate().unwrap()).unwrap();
    let leaf_key = KeyPair::generate().unwrap();
    let leaf = CertificateParams::new(vec!["localhost".to_owned()])
        .unwrap()
        .signed_by(&leaf_key, &ca)
        .unwrap();

    let provider = Arc::new(rustls::crypto::aws_lc_rs::default_provider());
    let config = rustls::ServerConfig::builder_with_provider(provider)
        .with_safe_default_protocol_versions()
        .unwrap()
        .with_no_client_auth()
        .with_single_cert(
            vec![leaf.der().clone()],
            PrivateKeyDer::Pkcs8(leaf_key.serialize_der().into()),
        )
        .unwrap();
    (ca.pem(), tokio_rustls::TlsAcceptor::from(Arc::new(config)))
}

#[tokio::test]
async fn a_private_ca_is_trusted_with_verification_on() {
    let (ca, acceptor) = private_ca();
    let backend = Backend::start_tls(vec![Reply::status(201)], acceptor).await;

    let untrusted = HttpTransport::builder(&backend.url).build().unwrap();
    let error = client(untrusted).emit(event()).await.unwrap_err();
    assert!(
        backend.requests().is_empty(),
        "an unknown CA is refused: {error}"
    );

    let trusted = HttpTransport::builder(&backend.url)
        .ca_cert_pem(ca)
        .build()
        .unwrap();
    client(trusted).emit(event()).await.unwrap();
    assert_eq!(backend.requests().len(), 1);
}
