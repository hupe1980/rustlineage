//! `rustlineage tail`.

use super::style::{BOLD, DIM, WARN, escape, paint, state};
use rustlineage::Event;
use std::time::Duration;

#[derive(clap::Args)]
pub struct Args {
    /// The server.
    #[arg(long, env = "OPENLINEAGE_URL", default_value = "http://127.0.0.1:5000")]
    url: String,
    /// The server's token, if it has one.
    #[arg(long, env = "RUSTLINEAGE_TOKEN", hide_env_values = true)]
    token: Option<String>,
    /// Start after this sequence number instead of from now (0: every recent event).
    #[arg(long)]
    after: Option<u64>,
    /// Print each event's JSON, one per line, instead of a summary.
    #[arg(long)]
    json: bool,
}

pub async fn run(args: Args) -> super::Result {
    let http = reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .build()?;
    let url = format!("{}/api/v1/stream", args.url.trim_end_matches('/'));
    let mut last = args.after;
    let mut wait = Duration::from_secs(1);
    loop {
        let mut request = match last {
            Some(after) => http.get(format!("{url}?after={after}")),
            None => http.get(&url),
        };
        if let Some(token) = args.token.as_deref().filter(|t| !t.is_empty()) {
            request = request.bearer_auth(token);
        }
        match request.send().await {
            Ok(response) if response.status() == reqwest::StatusCode::UNAUTHORIZED => {
                return Err(
                    "the server wants a token: pass --token or set RUSTLINEAGE_TOKEN".into(),
                );
            }
            Ok(response) if response.status().is_success() => {
                if last.is_none() {
                    anstream::eprintln!(
                        "{}",
                        paint(DIM, format!("following {} (Ctrl-C to stop)", args.url))
                    );
                }
                wait = Duration::from_secs(1);
                follow(response, &mut last, args.json).await;
                last.get_or_insert(0);
                anstream::eprintln!("{}", paint(WARN, "the stream ended; reconnecting"));
            }
            Ok(response) => anstream::eprintln!(
                "{}",
                paint(
                    WARN,
                    format!(
                        "{url} answered {}; retrying in {}s",
                        response.status(),
                        wait.as_secs()
                    )
                )
            ),
            Err(error) => anstream::eprintln!(
                "{}",
                paint(
                    WARN,
                    format!(
                        "cannot reach {}: {error}; retrying in {}s",
                        args.url,
                        wait.as_secs()
                    )
                )
            ),
        }
        tokio::time::sleep(wait).await;
        wait = (wait * 2).min(Duration::from_secs(10));
    }
}

/// Read server-sent events until the connection ends.
async fn follow(mut response: reqwest::Response, last: &mut Option<u64>, json: bool) {
    let mut buffer = String::new();
    while let Ok(Some(chunk)) = response.chunk().await {
        buffer.push_str(&String::from_utf8_lossy(&chunk));
        buffer = buffer.replace("\r\n", "\n");
        while let Some(end) = buffer.find("\n\n") {
            let block: String = buffer.drain(..end + 2).collect();
            let (mut id, mut kind, mut data) = (None, "message", String::new());
            for line in block.lines() {
                let (field, value) = line.split_once(':').unwrap_or((line, ""));
                let value = value.strip_prefix(' ').unwrap_or(value);
                match field {
                    "id" => id = value.parse().ok(),
                    "event" => {
                        kind = if value == "lagged" {
                            "lagged"
                        } else {
                            "lineage"
                        }
                    }
                    "data" => data.push_str(value),
                    _ => {}
                }
            }
            match kind {
                "lagged" => anstream::eprintln!(
                    "{}",
                    paint(
                        WARN,
                        format!(
                            "{} events were missed: they aged out before they could be sent",
                            escape(&data)
                        )
                    )
                ),
                _ if data.is_empty() => {}
                _ => {
                    if id.is_some() {
                        *last = id;
                    }
                    if json {
                        anstream::println!("{}", escape(&data));
                    } else {
                        anstream::println!("{}", line(&data));
                    }
                }
            }
        }
    }
}

/// One line per event: time, what happened, to what.
fn line(data: &str) -> String {
    let Ok(event) = serde_json::from_str::<Event>(data) else {
        return paint(DIM, escape(data));
    };
    let time = paint(DIM, event.event_time().strftime("%H:%M:%S"));
    match &event {
        Event::Run(e) => {
            let mut text = format!(
                "{time}  {}  {}",
                paint(state(e.event_type), format!("{:<8}", e.event_type.as_str())),
                paint(BOLD, escape(&format!("{}/{}", e.job.namespace, e.job.name))),
            );
            if !(e.inputs.is_empty() && e.outputs.is_empty()) {
                text += &format!("  {} → {}", names(&e.inputs), names(&e.outputs));
            }
            let id = e.run.run_id.to_string();
            text + &paint(DIM, format!("  run …{}", &id[id.len() - 8..]))
        }
        Event::Job(e) => format!(
            "{time}  {}  {}",
            paint(DIM, "JOB     "),
            paint(BOLD, escape(&format!("{}/{}", e.job.namespace, e.job.name)))
        ),
        Event::Dataset(e) => format!(
            "{time}  {}  {}",
            paint(DIM, "DATASET "),
            paint(
                BOLD,
                escape(&format!("{}/{}", e.dataset.namespace, e.dataset.name))
            )
        ),
    }
}

/// Up to two dataset names, then how many more; `·` for none.
fn names(datasets: &[rustlineage::Dataset]) -> String {
    let mut shown: Vec<String> = datasets
        .iter()
        .take(2)
        .map(|d| escape(&format!("{}/{}", d.namespace, d.name)).into_owned())
        .collect();
    if datasets.len() > 2 {
        shown.push(format!("+{} more", datasets.len() - 2));
    }
    if shown.is_empty() {
        "·".to_owned()
    } else {
        shown.join(", ")
    }
}
