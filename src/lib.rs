//! gpuq queues GPU work across SSH hosts for AI coding agents.
//!
//! `gpuq serve` runs the [`coordinator`] behind the HTTP [`api`]; every other
//! subcommand of the binary is a client of that API.

pub mod api;
pub mod config;
pub mod coordinator;
pub mod dispatch;
pub mod host;
pub mod model;
pub mod reconcile;
pub mod shell;
pub mod smi;
pub mod store;
pub mod units;
