//! `rustlineage check`.

use super::style::{BOLD, FAIL, OK, escape, paint};
use rustlineage::Event;
use serde_json::Value;
use std::io::Read;
use std::path::PathBuf;
use std::process::ExitCode;

#[derive(clap::Args)]
pub struct Args {
    /// JSON files (one event, an array of events, or JSON lines); `-` or nothing reads standard input.
    files: Vec<PathBuf>,
    /// Print only the events with problems.
    #[arg(short, long)]
    quiet: bool,
}

pub fn run(args: &Args) -> ExitCode {
    let stdin = [PathBuf::from("-")];
    let files = if args.files.is_empty() {
        &stdin[..]
    } else {
        &args.files[..]
    };
    let (mut valid, mut invalid) = (0, 0);
    for file in files {
        let name = if file.as_os_str() == "-" {
            "stdin".to_owned()
        } else {
            file.display().to_string()
        };
        let text = if file.as_os_str() == "-" {
            let mut text = String::new();
            std::io::stdin().read_to_string(&mut text).map(|_| text)
        } else {
            std::fs::read_to_string(file)
        };
        let text = match text {
            Ok(text) => text,
            Err(error) => {
                anstream::eprintln!("{} {}: {error}", paint(FAIL, "✗"), escape(&name));
                invalid += 1;
                continue;
            }
        };
        for (at, value) in documents(&text) {
            let place = escape(&format!("{name}{at}")).into_owned();
            match value
                .map_err(|e| e.to_string())
                .and_then(|v| serde_json::from_value::<Event>(v).map_err(|e| e.to_string()))
            {
                Err(error) => {
                    invalid += 1;
                    anstream::println!(
                        "{} {place}  not an OpenLineage event: {}",
                        paint(FAIL, "✗"),
                        escape(&error)
                    );
                }
                Ok(event) => match event.validate() {
                    Ok(()) => {
                        valid += 1;
                        if !args.quiet {
                            anstream::println!("{} {place}  {}", paint(OK, "✓"), describe(&event));
                        }
                    }
                    Err(problems) => {
                        invalid += 1;
                        anstream::println!("{} {place}  {}", paint(FAIL, "✗"), describe(&event));
                        for problem in problems {
                            anstream::println!(
                                "    {}  {}",
                                paint(BOLD, escape(&problem.path)),
                                escape(&problem.message)
                            );
                        }
                    }
                },
            }
        }
    }
    let summary = format!("{valid} valid, {invalid} invalid");
    if valid + invalid == 0 {
        anstream::eprintln!("{}", paint(FAIL, "no events found"));
        ExitCode::FAILURE
    } else if invalid == 0 {
        anstream::eprintln!("{}", paint(OK, summary));
        ExitCode::SUCCESS
    } else {
        anstream::eprintln!("{}", paint(FAIL, summary));
        ExitCode::FAILURE
    }
}

/// One JSON document (an event or an array of them), or else JSON lines; each with where it is.
fn documents(text: &str) -> Vec<(String, serde_json::Result<Value>)> {
    match serde_json::from_str::<Value>(text) {
        Ok(Value::Array(items)) => items
            .into_iter()
            .enumerate()
            .map(|(i, v)| (format!("[{i}]"), Ok(v)))
            .collect(),
        Ok(value) => vec![(String::new(), Ok(value))],
        Err(_) => text
            .lines()
            .enumerate()
            .filter(|(_, line)| !line.trim().is_empty())
            .map(|(i, line)| (format!(":{}", i + 1), serde_json::from_str(line)))
            .collect(),
    }
}

fn describe(event: &Event) -> String {
    let what = match event {
        Event::Run(e) => format!(
            "{} {}/{}",
            e.event_type.as_str(),
            e.job.namespace,
            e.job.name
        ),
        Event::Job(e) => format!("JOB {}/{}", e.job.namespace, e.job.name),
        Event::Dataset(e) => format!("DATASET {}/{}", e.dataset.namespace, e.dataset.name),
    };
    escape(&what).into_owned()
}
