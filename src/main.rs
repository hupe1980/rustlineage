//! `rustlineage`: serve lineage, follow it live, show its graph, check events.

mod cli;

use clap::{Parser, Subcommand};
use std::process::ExitCode;

/// OpenLineage from the command line.
#[derive(Parser)]
#[command(name = "rustlineage", version, about, propagate_version = true)]
struct Cli {
    #[command(subcommand)]
    command: Command,
}

#[derive(Subcommand)]
enum Command {
    /// Run a lineage server: any OpenLineage producer can send to it.
    Serve(cli::serve::Args),
    /// Follow a server's events live.
    Tail(cli::tail::Args),
    /// Show what feeds a dataset or job, and what depends on it.
    Graph(cli::graph::Args),
    /// Check OpenLineage events in files or standard input against the spec.
    Check(cli::check::Args),
}

fn main() -> ExitCode {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_writer(std::io::stderr)
        .with_target(false)
        .with_ansi(anstream::AutoStream::choice(&std::io::stderr()) != anstream::ColorChoice::Never)
        .init();
    let result = match cli.command {
        Command::Check(args) => return cli::check::run(&args),
        Command::Serve(args) => runtime().block_on(cli::serve::run(args)),
        Command::Graph(args) => runtime().block_on(cli::graph::run(args)),
        Command::Tail(args) => runtime().block_on(cli::tail::run(args)),
    };
    match result {
        Ok(()) => ExitCode::SUCCESS,
        Err(error) => {
            anstream::eprintln!(
                "{}error:{} {error}",
                cli::style::FAIL.render(),
                cli::style::FAIL.render_reset()
            );
            ExitCode::FAILURE
        }
    }
}

fn runtime() -> tokio::runtime::Runtime {
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()
        .expect("a tokio runtime")
}
