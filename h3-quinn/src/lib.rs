//! QUIC Transport implementation with Quinn
//!
//! This crate implements h3's QUIC traits with Quinn. It supports two versions of it, each behind
//! a feature. Both features can be enabled at the same time.
//!
//! - `quinn`, which is enabled by default, is for [quinn](https://crates.io/crates/quinn). Its
//!   types are at the root of this crate.
//! - `trev-quinn` is for [trev-quinn](https://crates.io/crates/trev-quinn), a fork of Quinn. Its
//!   types are in the `trev_quinn` module, which has the same contents as the root. It supports
//!   [`SendStream::reset_at`](h3::quic::SendStream::reset_at), which WebTransport uses. It needs
//!   Rust 1.88.
#![deny(missing_docs)]

#[cfg(feature = "quinn")]
mod upstream;
#[cfg(feature = "quinn")]
pub use upstream::*;

#[cfg(feature = "trev-quinn")]
pub mod trev_quinn;
