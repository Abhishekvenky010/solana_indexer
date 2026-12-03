//! The shared half of the project.
//!
//! A Rust binary (`src/main.rs`) is a sealed box: nothing else can import from
//! it. Now that there are two front ends -- the indexer and the API -- the
//! modules move here and both binaries become thin wrappers around this crate.
//!
//! The layering rule is unchanged, and now it is enforced by the compiler
//! across processes:
//!
//!   domain   imports nothing
//!   decoder  imports domain
//!   store    imports sqlx + domain
//!
//! Neither binary may add a `use` that breaks those arrows.

pub mod decoder;
pub mod domain;
pub mod metrics;
pub mod store;
