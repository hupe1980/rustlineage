//! The subcommands.

pub mod check;
pub mod demo;
pub mod graph;
pub mod serve;
pub mod style;
pub mod tail;

/// What a subcommand can fail with.
pub type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;

/// The server a command talks to.
#[derive(clap::Args)]
pub struct Server {
    /// The server.
    #[arg(long, env = "OPENLINEAGE_URL", default_value = "http://127.0.0.1:5000")]
    pub url: String,
    /// The server's token, if it has one.
    #[arg(long, env = "RUSTLINEAGE_TOKEN", hide_env_values = true)]
    token: Option<String>,
}

pub const TOKEN_WANTED: &str = "the server wants a token: pass --token or set RUSTLINEAGE_TOKEN";

impl Server {
    pub fn client() -> reqwest::Result<reqwest::Client> {
        reqwest::Client::builder()
            .connect_timeout(std::time::Duration::from_secs(5))
            .build()
    }

    /// A request for `/api/v1/{path}`, with the token.
    pub fn get(&self, http: &reqwest::Client, path: &str) -> reqwest::RequestBuilder {
        let request = http.get(format!("{}/api/v1/{path}", self.url.trim_end_matches('/')));
        match self.token.as_deref().filter(|t| !t.is_empty()) {
            Some(token) => request.bearer_auth(token),
            None => request,
        }
    }
}
