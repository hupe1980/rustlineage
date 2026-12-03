//! The subcommands.

pub mod check;
pub mod demo;
pub mod serve;
pub mod style;
pub mod tail;

/// What a subcommand can fail with.
pub type Result<T = ()> = std::result::Result<T, Box<dyn std::error::Error + Send + Sync>>;
