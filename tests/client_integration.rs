//! What an application embedding the client can see: the prepared event, the destination, the
//! configuration source; credentials as secrets; an explicit configuration file.
#![cfg(feature = "client")]

mod common;

use common::{Backend, Reply};
use rustlineage::{
    Client, CompositeTransport, ConfigSource, Destination, Error, Event, FileTransport,
    HttpTransport, Job, Prepared, Result, RunEvent, SecretString, Skip, Transport, async_trait,
};
use std::path::{Path, PathBuf};
use uuid::Uuid;

fn event(name: &str) -> RunEvent {
    RunEvent::start(Uuid::now_v7(), Job::new("ns", name))
}

/// An `openlineage.yml` in a fresh directory, sending to a file next to it.
fn config(extra: &str) -> (tempfile::TempDir, PathBuf, PathBuf) {
    let dir = tempfile::tempdir().unwrap();
    let sent = dir.path().join("sent.jsonl");
    let file = dir.path().join("openlineage.yml");
    let yaml = format!(
        "transport:\n  type: file\n  log_file_path: {}\n  append: true\n{extra}",
        sent.display()
    );
    std::fs::write(&file, yaml).unwrap();
    (dir, file, sent)
}

fn ready(prepared: Prepared) -> Event {
    match prepared {
        Prepared::Ready(event) => event,
        other => panic!("expected an event to send, got {other:?}"),
    }
}

const EXTRAS: &str = "tags:\n  job: { team: data }\n  run: { cost_center: \"4711\" }\nfacets:\n  environment_variables: [PATH]\n";

#[tokio::test]
async fn the_prepared_event_is_the_sent_event_byte_for_byte() {
    let (_dir, file, sent) = config(EXTRAS);
    let client = Client::from_file(&file).unwrap();

    let prepared = ready(client.prepare(event("job")).unwrap());
    let shown = serde_json::to_string(&prepared).unwrap();
    for key in [
        "cost_center",
        "team",
        "environmentVariables",
        "openlineage_client_version",
    ] {
        assert!(shown.contains(key), "{key} missing from {shown}");
    }
    assert!(shown.contains(client.producer()));

    client.emit(prepared).await.unwrap();
    let line = std::fs::read_to_string(&sent).unwrap();
    assert_eq!(line.trim_end(), shown);
}

#[test]
fn preparing_twice_changes_nothing() {
    let (_dir, file, _) = config(EXTRAS);
    let client = Client::from_file(&file).unwrap();
    let once = ready(client.prepare(event("job")).unwrap());
    let twice = ready(client.prepare(once.clone()).unwrap());
    assert_eq!(
        serde_json::to_string(&once).unwrap(),
        serde_json::to_string(&twice).unwrap()
    );
}

#[tokio::test]
async fn a_filtered_event_is_skipped_with_its_rule_and_not_sent() {
    let (_dir, file, sent) = config("filters:\n  - { type: regex, regex: \"tmp_.*\" }\n");
    let client = Client::from_file(&file).unwrap();
    let skipped = client.prepare(event("tmp_scratch")).unwrap();
    assert_eq!(
        skipped,
        Prepared::Skipped(Skip::Filtered {
            rule: "regex tmp_.*".into()
        })
    );
    assert_eq!(
        Skip::Filtered {
            rule: "regex tmp_.*".into()
        }
        .to_string(),
        "filtered by regex tmp_.*"
    );
    client.emit(event("tmp_scratch")).await.unwrap();
    assert!(!sent.exists());
}

#[test]
fn a_disabled_client_skips_everything() {
    let client = Client::disabled();
    assert_eq!(
        client.prepare(event("job")).unwrap(),
        Prepared::Skipped(Skip::Disabled)
    );
    assert_eq!(client.destination(), Destination::Disabled);
}

#[test]
fn an_invalid_event_fails_to_prepare_like_it_fails_to_emit() {
    let client = Client::builder().transport(Recording).build().unwrap();
    let error = client.prepare(event("")).unwrap_err();
    assert!(matches!(error, Error::Validation(_)), "{error}");
}

#[tokio::test]
async fn preparing_still_works_after_shutdown_but_sending_does_not() {
    let client = Client::builder().transport(Recording).build().unwrap();
    client.shutdown(std::time::Duration::from_secs(1)).await;
    ready(client.prepare(event("job")).unwrap());
    assert!(matches!(
        client.emit(event("job")).await,
        Err(Error::Closed)
    ));
    assert!(matches!(
        client.spawn_emit(event("job")),
        Err(Error::Closed)
    ));
}

#[derive(Debug)]
struct Recording;

#[async_trait]
impl Transport for Recording {
    async fn send(&self, _event: &Event) -> Result<()> {
        Ok(())
    }
}

#[test]
fn a_custom_transport_is_named_and_comes_from_code() {
    let client = Client::builder().transport(Recording).build().unwrap();
    match client.destination() {
        Destination::Custom { name } => assert!(name.ends_with("Recording"), "{name}"),
        other => panic!("{other:?}"),
    }
    assert_eq!(client.source(), &ConfigSource::Code);
    assert!(!client.destination().plaintext());
}

#[test]
fn a_composite_file_reports_every_child_and_its_plaintext_one() {
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("openlineage.yml");
    std::fs::write(
        &file,
        "transport:\n  type: composite\n  transports:\n    secure: { type: http, url: https://a.example.com }\n    clear: { type: http, url: http://b.example.com }\n",
    )
    .unwrap();
    let client = Client::from_file(&file).unwrap();
    assert_eq!(client.source(), &ConfigSource::File(file.clone()));
    let Destination::Composite(children) = client.destination() else {
        panic!("{:?}", client.destination());
    };
    assert_eq!(children.len(), 2);
    assert!(client.destination().plaintext());
}

#[test]
fn loopback_http_is_not_plaintext() {
    for url in [
        "http://localhost:5000",
        "http://127.0.0.1:5000",
        "http://[::1]:5000",
    ] {
        let client = Client::builder().url(url).build().unwrap();
        assert!(!client.destination().plaintext(), "{url}");
    }
}

#[test]
fn destinations_carry_no_credentials() {
    let client = Client::builder()
        .transport(
            CompositeTransport::new()
                .with(
                    "http",
                    HttpTransport::builder(
                        "https://u5er:pa55@lineage.example.com/?token=t0ken#fr4g",
                    )
                    .api_key(SecretString::from("s3cr3t"))
                    .header("x-key", SecretString::from("h3ader"))
                    .build()
                    .unwrap(),
                )
                .with("file", FileTransport::append("lineage.jsonl")),
        )
        .build()
        .unwrap();
    let shown = format!(
        "{} {:?} {:?}",
        client.destination(),
        client.destination(),
        client
    );
    for secret in ["u5er", "pa55", "t0ken", "fr4g", "s3cr3t", "h3ader"] {
        assert!(!shown.contains(secret), "{secret} in {shown}");
    }
    assert!(shown.contains("lineage.example.com"), "{shown}");
}

#[tokio::test]
async fn a_secret_api_key_is_sent_as_the_bearer_token() {
    let backend = Backend::start(vec![Reply::status(201)]).await;
    let key: SecretString = String::from("k3y").into();
    let builder = Client::builder().url(&backend.url).api_key(key);
    assert!(!format!("{builder:?}").contains("k3y"));
    let client = builder.build().unwrap();
    assert!(!format!("{client:?}").contains("k3y"));
    client.emit(event("job")).await.unwrap();
    let [request] = backend.requests().try_into().unwrap();
    assert_eq!(request.header("authorization"), Some("Bearer k3y"));
}

#[test]
fn a_missing_explicit_file_is_an_error_naming_it() {
    let path = Path::new("/nope/my-app/openlineage.yml");
    let error = Client::from_file(path).unwrap_err().to_string();
    assert!(error.contains("/nope/my-app/openlineage.yml"), "{error}");
}

#[test]
fn token_credentials_take_secrets_and_stay_out_of_debug() {
    let jwt = HttpTransport::builder("https://lineage.example.com")
        .jwt(
            SecretString::from("j3wt-key"),
            "https://iam.example.com/token",
        )
        .build()
        .unwrap();
    let oauth2 = HttpTransport::builder("https://lineage.example.com")
        .oauth2(
            "client",
            SecretString::from("0auth-secret"),
            "https://idp.example.com/token",
        )
        .build()
        .unwrap();
    let shown = format!(
        "{jwt:?} {oauth2:?} {} {}",
        jwt.destination(),
        oauth2.destination()
    );
    assert!(
        !shown.contains("j3wt-key") && !shown.contains("0auth-secret"),
        "{shown}"
    );
}
