//! `rustlineage graph`: what feeds a dataset or job, and what depends on it.

use super::Result;
use super::style::{BOLD, DIM, WARN, escape, paint, state};
use rustlineage::EventType;
use rustlineage::server::{Limits, Lineage, Store, StoredEvent, async_trait};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use std::collections::{BTreeMap, HashSet};
use std::fmt::Write;
use std::io::{BufRead, BufReader};
use std::path::PathBuf;

#[derive(clap::Args)]
pub struct Args {
    /// The dataset or job: its name, or any part of it that only one has.
    name: String,
    /// Its namespace, when the name alone is ambiguous.
    #[arg(long)]
    namespace: Option<String>,
    /// Whether it is a job or a dataset, when the name alone is ambiguous.
    #[arg(long = "type", value_enum)]
    kind: Option<Kind>,
    /// Which way to go.
    #[arg(long, value_enum, default_value = "both")]
    direction: Direction,
    /// Hops to follow, 20 at most.
    #[arg(long, default_value_t = 20)]
    depth: usize,
    /// Follow a dataset's columns instead.
    #[arg(long)]
    columns: bool,
    /// How to print it.
    #[arg(long, value_enum, default_value = "tree")]
    format: Format,
    /// Read this JSON lines file instead of asking a server. It is not changed or locked.
    #[arg(long, value_name = "FILE")]
    file: Option<PathBuf>,
    #[command(flatten)]
    server: super::Server,
}

#[derive(Clone, Copy, PartialEq, Eq, Debug, Serialize, Deserialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
enum Kind {
    Job,
    Dataset,
    #[value(skip)]
    Column,
}

impl Kind {
    fn as_str(self) -> &'static str {
        match self {
            Self::Job => "job",
            Self::Dataset => "dataset",
            Self::Column => "column",
        }
    }
}

#[derive(Clone, Copy, PartialEq, Eq, Serialize, clap::ValueEnum)]
#[serde(rename_all = "lowercase")]
enum Direction {
    Upstream,
    Downstream,
    Both,
}

#[derive(Clone, Copy, clap::ValueEnum)]
enum Format {
    /// Text, for the terminal.
    Tree,
    /// A Mermaid flowchart, for Markdown.
    Mermaid,
    /// The server's answer.
    Json,
}

#[derive(Debug, Deserialize)]
struct Hit {
    #[serde(rename = "type")]
    kind: Kind,
    namespace: String,
    name: String,
}

#[derive(Deserialize)]
struct Graph {
    nodes: Vec<Node>,
    edges: Vec<Edge>,
    truncated: bool,
}

#[derive(Deserialize)]
struct Node {
    id: String,
    #[serde(rename = "type")]
    kind: Kind,
    namespace: String,
    name: String,
    field: Option<String>,
    state: Option<EventType>,
}

#[derive(Deserialize)]
struct Edge {
    from: String,
    to: String,
}

/// The parameters of `GET /api/v1/lineage`.
#[derive(Serialize)]
struct Query<'a> {
    #[serde(rename = "type")]
    kind: Kind,
    namespace: &'a str,
    name: &'a str,
    depth: usize,
    direction: Direction,
    columns: bool,
}

const MAX_HITS: usize = 100;

/// Where the answers come from.
enum Source<'a> {
    File(Lineage),
    Server(&'a super::Server, reqwest::Client),
}

impl Source<'_> {
    async fn search(&self, name: &str) -> Result<Vec<Hit>> {
        let hits = match self {
            Self::File(lineage) => serde_json::to_value(lineage.search(name, MAX_HITS))?,
            Self::Server(server, http) => {
                let request = server.get(http, "search");
                let request = request.query(&[("q", name)]).query(&[("limit", MAX_HITS)]);
                ask(server, request).await?["hits"].take()
            }
        };
        Ok(serde_json::from_value(hits)?)
    }

    async fn graph(&self, query: &Query<'_>) -> Result<Value> {
        match self {
            Self::File(lineage) => {
                let query = serde_json::from_value(serde_json::to_value(query)?)?;
                Ok(serde_json::to_value(lineage.graph(&query))?)
            }
            Self::Server(server, http) => {
                ask(server, server.get(http, "lineage").query(query)).await
            }
        }
    }
}

async fn ask(server: &super::Server, request: reqwest::RequestBuilder) -> Result<Value> {
    let response = request
        .send()
        .await
        .map_err(|e| format!("cannot reach {}: {e}", server.url))?;
    match response.status() {
        reqwest::StatusCode::UNAUTHORIZED => Err(super::TOKEN_WANTED.into()),
        status if status.is_success() => Ok(response.json().await?),
        status => Err(format!("{} answered {status}", server.url).into()),
    }
}

pub async fn run(args: Args) -> Result {
    let source = match &args.file {
        Some(path) => Source::File(read(path).await?),
        None => Source::Server(&args.server, super::Server::client()?),
    };
    let start = pick(&args, source.search(&args.name).await?)?;
    if args.columns && start.kind == Kind::Job {
        return Err("--columns starts from a dataset; this is a job".into());
    }
    let answer = source
        .graph(&Query {
            kind: start.kind,
            namespace: &start.namespace,
            name: &start.name,
            depth: args.depth,
            direction: args.direction,
            columns: args.columns,
        })
        .await?;
    if matches!(args.format, Format::Json) {
        anstream::println!("{}", serde_json::to_string_pretty(&answer)?);
        return Ok(());
    }
    let graph: Graph = serde_json::from_value(answer)?;
    if graph.truncated {
        anstream::eprintln!(
            "{}",
            paint(
                WARN,
                "the graph was cut short: lower --depth or pick a --direction"
            )
        );
    }
    let text = match args.format {
        Format::Mermaid => mermaid(&graph),
        _ => tree(&start, &graph, args.direction),
    };
    anstream::print!("{text}");
    Ok(())
}

/// The one dataset or job that is meant: by its exact name, else the only one found.
fn pick(args: &Args, hits: Vec<Hit>) -> Result<Hit> {
    let mut hits: Vec<Hit> = hits
        .into_iter()
        .filter(|hit| args.kind.is_none_or(|kind| kind == hit.kind))
        .filter(|hit| {
            args.namespace
                .as_ref()
                .is_none_or(|ns| *ns == hit.namespace)
        })
        .collect();
    if hits.iter().any(|hit| hit.name == args.name) {
        hits.retain(|hit| hit.name == args.name);
    }
    match hits.len() {
        0 => Err(format!("no job or dataset matches {:?}", args.name).into()),
        1 => Ok(hits.remove(0)),
        n => {
            let mut text = format!(
                "{:?} matches {n}{}; give the full name, --namespace or --type:",
                args.name,
                if n >= MAX_HITS { " or more" } else { "" }
            );
            for hit in hits.iter().take(10) {
                let line = format!("{}  {}  {}", hit.kind.as_str(), hit.namespace, hit.name);
                let _ = write!(text, "\n  {}", escape(&line));
            }
            if n > 10 {
                let _ = write!(text, "\n  and {} more", n - 10);
            }
            Err(text.into())
        }
    }
}

/// A file of events, read once. Unlike the server's store it leaves the file as it is.
struct ReadOnly(PathBuf);

#[async_trait]
impl Store for ReadOnly {
    async fn append(&self, _: &[StoredEvent]) -> std::io::Result<()> {
        Err(std::io::ErrorKind::ReadOnlyFilesystem.into())
    }

    async fn replay(&self, each: &mut (dyn FnMut(StoredEvent) + Send)) -> std::io::Result<()> {
        let file = BufReader::new(std::fs::File::open(&self.0)?);
        for (line, number) in file.split(b'\n').zip(1..) {
            let line = line?;
            let line = line.trim_ascii();
            if !line.is_empty() {
                each(StoredEvent::new(number, String::from_utf8_lossy(line)));
            }
        }
        Ok(())
    }
}

async fn read(path: &std::path::Path) -> Result<Lineage> {
    Lineage::open_with(ReadOnly(path.to_owned()), Limits::default())
        .await
        .map_err(|e| format!("cannot read {}: {e}", path.display()).into())
}

type Neighbours<'a> = BTreeMap<&'a str, Vec<&'a str>>;

fn tree(start: &Hit, graph: &Graph, direction: Direction) -> String {
    let nodes: BTreeMap<&str, &Node> = graph.nodes.iter().map(|n| (&*n.id, n)).collect();
    let (mut up, mut down) = (Neighbours::new(), Neighbours::new());
    for edge in &graph.edges {
        up.entry(&edge.to).or_default().push(&edge.from);
        down.entry(&edge.from).or_default().push(&edge.to);
    }
    // The start itself; for column lineage, each of the dataset's columns.
    let columns = graph.nodes.iter().any(|n| n.kind == Kind::Column);
    let roots: Vec<&Node> = graph
        .nodes
        .iter()
        .filter(|n| n.name == start.name && n.namespace == start.namespace)
        .filter(|n| columns || n.kind == start.kind)
        .collect();
    let mut out = String::new();
    if roots.is_empty() {
        let _ = writeln!(
            out,
            "{}  no column lineage",
            paint(BOLD, escape(&start.name))
        );
    }
    for root in roots {
        let _ = writeln!(out, "{}", label(root));
        for (title, side, wanted) in [
            ("upstream", &up, direction != Direction::Downstream),
            ("downstream", &down, direction != Direction::Upstream),
        ] {
            if !wanted {
                continue;
            }
            if side.contains_key(&*root.id) {
                let _ = writeln!(out, "{title}");
                let mut seen = HashSet::from([&*root.id]);
                branch(&mut out, &nodes, side, &root.id, "", &mut seen);
            } else {
                let _ = writeln!(out, "{title}  {}", paint(DIM, "none"));
            }
        }
    }
    out
}

/// Print what follows `id`. A node reached again is named, not followed again.
fn branch<'a>(
    out: &mut String,
    nodes: &BTreeMap<&str, &'a Node>,
    side: &Neighbours<'a>,
    id: &str,
    indent: &str,
    seen: &mut HashSet<&'a str>,
) {
    let next = side.get(id).map(Vec::as_slice).unwrap_or_default();
    for (i, next_id) in next.iter().enumerate() {
        let Some(node) = nodes.get(next_id) else {
            continue;
        };
        let last = i + 1 == next.len();
        let again = !seen.insert(next_id) && side.contains_key(next_id);
        let _ = writeln!(
            out,
            "{indent}{} {}{}",
            if last { "└─" } else { "├─" },
            label(node),
            if again {
                paint(DIM, "  (see above)")
            } else {
                String::new()
            },
        );
        if !again {
            let indent = format!("{indent}{}", if last { "   " } else { "│  " });
            branch(out, nodes, side, next_id, &indent, seen);
        }
    }
}

fn label(node: &Node) -> String {
    let name = match &node.field {
        Some(field) => format!("{}.{field}", node.name),
        None => node.name.clone(),
    };
    let kind = node.kind.as_str();
    let mut text = format!(
        "{}  {}",
        paint(BOLD, escape(&name)),
        paint(DIM, escape(&format!("{kind} in {}", node.namespace)))
    );
    if let Some(now) = node.state {
        text += &format!("  {}", paint(state(now), now.as_str()));
    }
    text
}

fn mermaid(graph: &Graph) -> String {
    let mut out = String::from("flowchart LR\n");
    let mut ids = BTreeMap::new();
    for (i, node) in graph.nodes.iter().enumerate() {
        ids.insert(&*node.id, i);
        let field = node.field.as_ref().map(|f| format!(".{f}"));
        let name = quote(&format!("{}{}", node.name, field.unwrap_or_default()));
        let (open, close) = match node.kind {
            Kind::Job => ("[", "]"),
            Kind::Dataset => ("[(", ")]"),
            Kind::Column => ("([", "])"),
        };
        let _ = writeln!(out, "  n{i}{open}\"{name}\"{close}");
    }
    for edge in &graph.edges {
        if let (Some(from), Some(to)) = (ids.get(&*edge.from), ids.get(&*edge.to)) {
            let _ = writeln!(out, "  n{from} --> n{to}");
        }
    }
    out
}

/// A name inside a Mermaid label: everything that could mean something there as a character code.
fn quote(name: &str) -> String {
    let mut out = String::new();
    for c in name.chars() {
        if c.is_alphanumeric() || " ._-/:".contains(c) {
            out.push(c);
        } else {
            let _ = write!(out, "#{};", u32::from(c));
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    fn node(id: &str, kind: Kind) -> Node {
        Node {
            id: id.into(),
            kind,
            namespace: "ns".into(),
            name: id.into(),
            field: None,
            state: None,
        }
    }

    fn graph(nodes: &[(&str, Kind)], edges: &[(&str, &str)]) -> Graph {
        Graph {
            nodes: nodes.iter().map(|(id, kind)| node(id, *kind)).collect(),
            edges: edges
                .iter()
                .map(|(from, to)| Edge {
                    from: (*from).into(),
                    to: (*to).into(),
                })
                .collect(),
            truncated: false,
        }
    }

    fn plain(text: &str) -> String {
        anstream::adapter::strip_str(text).to_string()
    }

    #[test]
    fn a_cycle_ends_and_a_repeated_node_is_marked() {
        use Kind::{Dataset, Job};
        let graph = graph(
            &[("a", Dataset), ("j", Job), ("b", Dataset), ("k", Job)],
            &[("a", "j"), ("a", "k"), ("j", "b"), ("k", "b"), ("b", "k")],
        );
        let start = Hit {
            kind: Dataset,
            namespace: "ns".into(),
            name: "a".into(),
        };
        let text = plain(&tree(&start, &graph, Direction::Downstream));
        assert_eq!(
            text,
            "a  dataset in ns\n\
             downstream\n\
             ├─ j  job in ns\n\
             │  └─ b  dataset in ns\n\
             │     └─ k  job in ns\n\
             │        └─ b  dataset in ns  (see above)\n\
             └─ k  job in ns  (see above)\n"
        );
    }

    #[test]
    fn names_cannot_drive_the_terminal_or_leave_a_mermaid_label() {
        let hostile = "x\u{1b}[2J\"]; click n0 \"javascript:alert(1)<b>";
        let graph = graph(&[(hostile, Kind::Job)], &[]);
        assert!(!plain(&label(&graph.nodes[0])).contains('\u{1b}'));
        let text = mermaid(&graph);
        assert_eq!(text.lines().count(), 2);
        assert_eq!(text.matches('"').count(), 2, "{text}");
        assert!(!text.contains(['<', '(', '\u{1b}']), "{text}");
    }
}
