//! Every configuration source, precedence and refusal.

use super::*;
use crate::{Event, Job, RunEvent};
use std::sync::Mutex;

thread_local! {
    static CAPTURED: std::cell::RefCell<Option<Arc<Mutex<Vec<u8>>>>> = const { std::cell::RefCell::new(None) };
}

struct ThreadSink;

impl std::io::Write for ThreadSink {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        CAPTURED.with(|c| {
            if let Some(buffer) = &*c.borrow() {
                buffer.lock().unwrap().extend_from_slice(buf);
            }
        });
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

/// Log lines of the current thread while `f` runs.
fn logs<T>(f: impl FnOnce() -> T) -> (T, String) {
    static INSTALL: std::sync::Once = std::sync::Once::new();
    INSTALL.call_once(|| {
        let subscriber = tracing_subscriber::fmt()
            .with_writer(|| ThreadSink)
            .with_ansi(false)
            .finish();
        tracing::subscriber::set_global_default(subscriber).unwrap();
    });
    let buffer = Arc::new(Mutex::new(Vec::new()));
    CAPTURED.with(|c| *c.borrow_mut() = Some(Arc::clone(&buffer)));
    let result = f();
    CAPTURED.with(|c| *c.borrow_mut() = None);
    let text = String::from_utf8_lossy(&buffer.lock().unwrap()).into_owned();
    (result, text)
}

struct Env {
    dir: tempfile::TempDir,
    vars: BTreeMap<String, String>,
}

impl Env {
    fn new() -> Self {
        let dir = tempfile::tempdir().unwrap();
        let home = dir.path().join("home");
        let work = dir.path().join("work");
        std::fs::create_dir_all(&home).unwrap();
        std::fs::create_dir_all(&work).unwrap();
        let vars = BTreeMap::from([("HOME".into(), home.display().to_string())]);
        Self { dir, vars }
    }

    fn var(mut self, name: &str, value: &str) -> Self {
        self.vars.insert(name.into(), value.into());
        self
    }

    fn work(&self) -> PathBuf {
        self.dir.path().join("work")
    }

    fn file(self, relative: &str, text: &str) -> Self {
        let path = self.dir.path().join(relative);
        std::fs::create_dir_all(path.parent().unwrap()).unwrap();
        std::fs::write(path, text).unwrap();
        self
    }

    fn load(&self) -> Result<Loaded> {
        from_vars(&self.vars, Lookup::Discover(Some(self.work())))
    }

    fn transport(&self) -> String {
        format!("{:?}", self.load().unwrap().transport)
    }

    fn error(&self) -> (String, String, String) {
        match self.load() {
            Err(Error::Config {
                origin,
                key,
                message,
            }) => (origin, key, message),
            Err(other) => panic!("expected a configuration error, got {other:?}"),
            Ok(_) => panic!("expected a configuration error"),
        }
    }
}

const HTTP_YAML: &str = "transport:\n  type: http\n  url: https://lineage.example.com/?token=t0ken\n  auth:\n    type: api_key\n    apiKey: k3y\n";

#[test]
fn the_working_directory_file_is_used_and_announced_without_credentials() {
    let env = Env::new().file("work/openlineage.yml", HTTP_YAML);
    let (loaded, log) = logs(|| env.load().unwrap());
    let debug = format!("{:?}", loaded.transport);
    assert!(
        debug.contains("HttpTransport") && debug.contains("lineage.example.com"),
        "{debug}"
    );
    let announced: Vec<&str> = log
        .lines()
        .filter(|l| l.contains("OpenLineage client configured"))
        .collect();
    assert_eq!(announced.len(), 1, "{log}");
    assert!(announced[0].contains("work/openlineage.yml"), "{log}");
    assert!(
        announced[0].contains("https://lineage.example.com/"),
        "{log}"
    );
    assert!(
        !log.contains("t0ken")
            && !log.contains("k3y")
            && !debug.contains("t0ken")
            && !debug.contains("k3y"),
        "{log}{debug}"
    );
}

#[test]
fn openlineage_config_names_the_file() {
    let env = Env::new()
        .file("elsewhere/ol.yml", "transport:\n  type: console\n")
        .file("work/openlineage.yml", HTTP_YAML);
    let path = env
        .dir
        .path()
        .join("elsewhere/ol.yml")
        .display()
        .to_string();
    let env = env.var("OPENLINEAGE_CONFIG", &path);
    assert!(env.transport().contains("ConsoleTransport"));
}

#[test]
fn a_missing_openlineage_config_file_is_an_error() {
    let (origin, key, message) = Env::new()
        .var("OPENLINEAGE_CONFIG", "/nope/openlineage.yml")
        .error();
    assert_eq!(
        (origin.as_str(), key.as_str()),
        ("OPENLINEAGE_CONFIG", "(file)")
    );
    assert!(message.contains("/nope/openlineage.yml"));
}

#[test]
fn the_home_file_is_the_last_resort() {
    let env = Env::new().file(
        "home/.openlineage/openlineage.yml",
        "transport:\n  type: console\n",
    );
    assert!(env.transport().contains("ConsoleTransport"));
}

#[test]
fn double_underscore_variables_configure_the_transport() {
    let env = Env::new()
        .var("OPENLINEAGE__TRANSPORT__TYPE", "http")
        .var("OPENLINEAGE__TRANSPORT__URL", "https://env.example.com")
        .var(
            "OPENLINEAGE__TRANSPORT__AUTH",
            r#"{"type":"api_key","apiKey":"k"}"#,
        );
    let (loaded, log) = logs(|| env.load().unwrap());
    assert!(format!("{:?}", loaded.transport).contains("env.example.com"));
    assert!(log.contains("OPENLINEAGE__ variables"), "{log}");
}

#[test]
fn the_file_wins_over_variables_key_by_key() {
    let env = Env::new()
        .file(
            "work/openlineage.yml",
            "transport:\n  type: http\n  url: https://file.example.com\n",
        )
        .var("OPENLINEAGE__TRANSPORT__URL", "https://env.example.com")
        .var("OPENLINEAGE__TRANSPORT__ENDPOINT", "custom/path");
    let debug = env.transport();
    assert!(debug.contains("file.example.com/custom/path"), "{debug}");
}

#[test]
fn a_secret_from_a_variable_completes_the_file() {
    let env = Env::new()
        .file(
            "work/openlineage.yml",
            "transport:\n  type: http\n  url: https://x.test\n  auth:\n    type: api_key\n",
        )
        .var("OPENLINEAGE__TRANSPORT__AUTH__APIKEY", "k3y");
    assert!(env.transport().contains("auth: true"));
}

#[test]
fn openlineage_url_builds_an_http_transport() {
    let env = Env::new()
        .var("OPENLINEAGE_URL", "https://legacy.example.com")
        .var("OPENLINEAGE_ENDPOINT", "v2/events")
        .var("OPENLINEAGE_API_KEY", "k");
    let (loaded, log) = logs(|| env.load().unwrap());
    let debug = format!("{:?}", loaded.transport);
    assert!(
        debug.contains("legacy.example.com/v2/events") && debug.contains("auth: true"),
        "{debug}"
    );
    assert!(log.contains("source=OPENLINEAGE_URL"), "{log}");
}

#[test]
fn openlineage_url_joins_a_composite_as_default_http() {
    let env = Env::new()
        .file(
            "work/openlineage.yml",
            "transport:\n  type: composite\n  transports:\n    local:\n      type: console\n",
        )
        .var("OPENLINEAGE_URL", "https://legacy.example.com");
    let debug = env.transport();
    assert!(
        debug.contains("default_http") && debug.contains("local"),
        "{debug}"
    );
}

#[test]
fn nothing_configured_means_the_console_with_a_warning() {
    let env = Env::new();
    let (loaded, log) = logs(|| env.load().unwrap());
    assert!(format!("{:?}", loaded.transport).contains("ConsoleTransport"));
    assert!(
        log.contains("WARN") && log.contains("no OpenLineage transport configured"),
        "{log}"
    );
}

#[test]
fn disabled_wins_over_everything() {
    let env = Env::new()
        .file("work/openlineage.yml", HTTP_YAML)
        .var("OPENLINEAGE_DISABLED", "TRUE");
    assert!(env.load().unwrap().disabled);
    let env = Env::new().var("OPENLINEAGE_DISABLED", "false");
    assert!(!env.load().unwrap().disabled);
}

#[test]
fn unknown_and_python_only_types_are_refused_by_name() {
    let (_, key, message) = Env::new()
        .var("OPENLINEAGE__TRANSPORT__TYPE", "carrier_pigeon")
        .error();
    assert_eq!(key, "transport.type");
    assert!(
        message.contains("carrier_pigeon") && message.contains("http, console"),
        "{message}"
    );
    let (_, _, message) = Env::new()
        .var("OPENLINEAGE__TRANSPORT__TYPE", "datadog")
        .error();
    assert!(message.contains("Python-only"), "{message}");
}

#[test]
fn a_malformed_value_names_its_key_and_file() {
    let env = Env::new().file(
        "work/openlineage.yml",
        "transport:\n  type: http\n  url: https://x.test\n  timeout: soon\n",
    );
    let (origin, key, _) = env.error();
    assert!(origin.ends_with("work/openlineage.yml"), "{origin}");
    assert_eq!(key, "transport.timeout");
}

#[test]
fn a_malformed_secret_is_not_echoed() {
    let env = Env::new().file(
        "work/openlineage.yml",
        "transport:\n  type: http\n  url: https://x.test\n  auth:\n    type: oauth2\n    clientId: id\n    clientSecret: [s3cr3t]\n    tokenEndpoint: https://t.test\n",
    );
    let (_, key, message) = env.error();
    assert!(key.contains("auth"), "{key}");
    assert!(!message.contains("s3cr3t"), "{message}");
}

#[test]
fn verify_false_is_refused() {
    let env = Env::new().file(
        "work/openlineage.yml",
        "transport:\n  type: http\n  url: https://x.test\n  verify: false\n",
    );
    let (_, key, message) = env.error();
    assert_eq!(key, "transport.verify");
    assert!(message.contains("caCertPath"), "{message}");
}

#[test]
fn a_custom_ca_without_a_certificate_is_named() {
    let env = Env::new().file("certs/ca.pem", "not a certificate");
    let ca = env.dir.path().join("certs/ca.pem").display().to_string();
    let env = env.file(
        "work/openlineage.yml",
        &format!(
            "transport:\n  type: http\n  url: https://x.test\n  sslContext:\n    caCertPath: {ca}\n"
        ),
    );
    let (_, key, message) = env.error();
    assert_eq!(key, "transport.sslContext.caCertPath");
    assert!(message.contains("no PEM certificate"), "{message}");
}

#[test]
fn an_alias_bomb_is_refused_promptly() {
    let mut yaml = String::from("a: &a [x, x, x, x, x, x, x, x, x, x]\n");
    let names = ["b", "c", "d", "e", "f", "g", "h", "i", "j"];
    let mut previous = "a";
    for name in names {
        yaml.push_str(&format!("{name}: &{name} [*{previous}, *{previous}, *{previous}, *{previous}, *{previous}, *{previous}, *{previous}, *{previous}, *{previous}, *{previous}]\n"));
        previous = name;
    }
    let env = Env::new().file("work/openlineage.yml", &yaml);
    let started = std::time::Instant::now();
    let (origin, _, _) = env.error();
    assert!(origin.ends_with("openlineage.yml"));
    assert!(
        started.elapsed() < std::time::Duration::from_millis(500),
        "{:?}",
        started.elapsed()
    );
}

#[test]
fn an_oversized_file_is_refused_unread() {
    let env = Env::new().file(
        "work/openlineage.yml",
        &format!("# {}\n", "x".repeat(1024 * 1024)),
    );
    let (_, _, message) = env.error();
    assert!(message.contains("1 MiB"), "{message}");
}

#[test]
fn http_retry_settings_become_the_policy() {
    let env = Env::new().file(
        "work/openlineage.yml",
        "transport:\n  type: http\n  url: https://x.test\n  retry:\n    total: 2\n    backoff_factor: 0.1\n",
    );
    let retry = env.load().unwrap().retry.unwrap();
    assert_eq!(
        retry,
        RetryPolicy::default()
            .attempts(3)
            .backoff(Duration::from_millis(100))
    );
}

#[test]
fn file_kafka_and_composite_sections() {
    let env = Env::new().file(
        "work/openlineage.yml",
        "transport:\n  type: composite\n  sort_transports: true\n  transports:\n    - type: file\n      log_file_path: /tmp/ol.jsonl\n      append: true\n      priority: 1\n    - type: console\n      name: screen\n      priority: 5\n",
    );
    let debug = env.transport();
    let (screen, file) = (
        debug.find("screen").unwrap(),
        debug.find("FileTransport").unwrap(),
    );
    assert!(screen < file, "higher priority first: {debug}");
    assert!(debug.contains("append: true"), "{debug}");
}

#[cfg(feature = "kafka")]
#[test]
fn a_kafka_section_needs_bootstrap_servers() {
    let env = Env::new().file(
        "work/openlineage.yml",
        "transport:\n  type: kafka\n  topic: t\n  config:\n    acks: all\n",
    );
    let (_, key, message) = env.error();
    assert_eq!(key, "transport.config");
    assert_eq!(message, "bootstrap.servers is required");
}

#[derive(Debug, Default)]
struct Collect(Mutex<Vec<Event>>);

#[async_trait::async_trait]
impl Transport for Collect {
    async fn send(&self, event: &Event) -> Result<()> {
        self.0.lock().unwrap().push(event.clone());
        Ok(())
    }
}

#[tokio::test]
async fn environment_variables_tags_and_filters_shape_events() {
    let env = Env::new()
        .file(
            "work/openlineage.yml",
            "facets:\n  environment_variables: [PATH, OPENLINEAGE_TEST_UNSET]\ntags:\n  job:\n    team: data\n  run:\n    attempt: 2\nfilters:\n  - type: exact\n    match: noisy\n  - type: regex\n    regex: 'tmp_.*'\ntransport:\n  type: console\n",
        );
    let loaded = env.load().unwrap();
    let collect = Arc::new(Collect::default());
    let client = crate::Client::builder()
        .transport_arc(collect.clone())
        .extras(loaded.extras)
        .build()
        .unwrap();
    for name in ["etl", "noisy", "tmp_scratch", "not_tmp_"] {
        client
            .emit(RunEvent::start(uuid::Uuid::now_v7(), Job::new("ns", name)))
            .await
            .unwrap();
    }
    let events = collect.0.lock().unwrap();
    let names: Vec<&str> = events
        .iter()
        .map(|e| match e {
            Event::Run(run) => run.job.name.as_str(),
            _ => unreachable!(),
        })
        .collect();
    assert_eq!(names, ["etl", "not_tmp_"]);
    let json = serde_json::to_value(&events[0]).unwrap();
    let env_vars = &json["run"]["facets"]["environmentVariables"]["environmentVariables"];
    assert_eq!(env_vars[0]["name"], "PATH");
    assert_eq!(
        env_vars.as_array().unwrap().len(),
        1,
        "unset variables are left out"
    );
    let run_tags = json["run"]["facets"]["tags"]["tags"].as_array().unwrap();
    assert!(
        run_tags
            .iter()
            .any(|t| t["key"] == "attempt" && t["value"] == "2" && t["source"] == "USER")
    );
    assert!(
        run_tags.iter().any(
            |t| t["key"] == "openlineage_client_version" && t["source"] == "OPENLINEAGE_CLIENT"
        )
    );
    let job_tags = json["job"]["facets"]["tags"]["tags"].as_array().unwrap();
    assert!(
        job_tags
            .iter()
            .any(|t| t["key"] == "team" && t["value"] == "data")
    );
}

#[test]
fn a_bad_filter_regex_names_the_filter() {
    let env = Env::new().file(
        "work/openlineage.yml",
        "filters:\n  - type: regex\n    regex: '('\ntransport:\n  type: console\n",
    );
    let (_, key, _) = env.error();
    assert_eq!(key, "filters[0].regex");
}

impl Env {
    fn load_explicit(&self, relative: &str) -> Result<Loaded> {
        from_vars(
            &self.vars,
            Lookup::Explicit(&self.dir.path().join(relative)),
        )
    }
}

#[test]
fn an_explicit_file_replaces_discovery_and_keeps_the_overlays() {
    let env = Env::new()
        .file(
            "app/lineage.yml",
            "transport:\n  type: http\n  url: https://app.example.com\n",
        )
        .file("work/openlineage.yml", "transport:\n  type: console\n")
        .var("OPENLINEAGE_CONFIG", "/nope/ignored.yml")
        .var("OPENLINEAGE__TRANSPORT__ENDPOINT", "custom/path");
    let loaded = env.load_explicit("app/lineage.yml").unwrap();
    assert_eq!(
        loaded.transport.destination().to_string(),
        "https://app.example.com/custom/path"
    );
    assert_eq!(
        loaded.source,
        ConfigSource::File(env.dir.path().join("app/lineage.yml"))
    );
}

#[test]
fn a_missing_explicit_file_fails_without_falling_back() {
    let env = Env::new().file("work/openlineage.yml", "transport:\n  type: console\n");
    let Err(Error::Config {
        origin, message, ..
    }) = env.load_explicit("app/missing.yml")
    else {
        panic!("expected a configuration error");
    };
    assert_eq!(origin, "Client::from_file");
    assert!(message.contains("app/missing.yml"), "{message}");
}

#[test]
fn disabled_wins_over_an_explicit_file() {
    let env = Env::new()
        .file("app/lineage.yml", HTTP_YAML)
        .var("OPENLINEAGE_DISABLED", "true");
    let loaded = env.load_explicit("app/lineage.yml").unwrap();
    assert!(loaded.disabled);
    assert_eq!(loaded.source, ConfigSource::Env);
}

#[test]
fn every_source_is_reported() {
    let url = Env::new().var("OPENLINEAGE_URL", "http://lineage.internal:5000");
    let loaded = url.load().unwrap();
    assert_eq!(loaded.source, ConfigSource::Env);
    assert!(loaded.transport.destination().plaintext());

    let variables = Env::new()
        .var("OPENLINEAGE__TRANSPORT__TYPE", "http")
        .var("OPENLINEAGE__TRANSPORT__URL", "https://lineage.example.com");
    assert_eq!(variables.load().unwrap().source, ConfigSource::Env);

    let nothing = Env::new().load().unwrap();
    assert_eq!(nothing.source, ConfigSource::Default);
    assert_eq!(nothing.transport.destination(), crate::Destination::Console);
}

#[test]
fn the_announcement_is_the_destination() {
    let env = Env::new().file(
        "work/openlineage.yml",
        "transport:\n  type: composite\n  transports:\n    a: { type: http, url: https://a.example.com }\n    b: { type: file, log_file_path: /tmp/l.jsonl }\n",
    );
    let (loaded, log) = logs(|| env.load().unwrap());
    let destination = loaded.transport.destination().to_string();
    assert_eq!(
        destination,
        "composite of https://a.example.com/api/v1/lineage, file /tmp/l.jsonl"
    );
    assert!(log.contains(&destination), "{log}");
}

#[cfg(feature = "kafka")]
#[test]
fn kafka_without_tls_is_plaintext_and_keeps_its_password_out() {
    let yaml = |protocol: &str| {
        format!(
            "transport:\n  type: kafka\n  topic: lineage\n  config:\n    bootstrap.servers: kafka.internal:9092\n    security.protocol: {protocol}\n    sasl.mechanism: PLAIN\n    sasl.username: u\n    sasl.password: s3cr3t\n"
        )
    };
    let clear = Env::new().file("work/openlineage.yml", &yaml("SASL_PLAINTEXT"));
    let destination = clear.load().unwrap().transport.destination();
    assert!(destination.plaintext());
    let shown = format!("{destination} {destination:?}");
    assert!(
        shown.contains("kafka.internal:9092") && !shown.contains("s3cr3t"),
        "{shown}"
    );

    let tls = Env::new().file("work/openlineage.yml", &yaml("SASL_SSL"));
    assert!(!tls.load().unwrap().transport.destination().plaintext());
}
