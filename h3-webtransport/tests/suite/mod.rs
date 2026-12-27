//! The tests, which run with each version of Quinn that h3-quinn supports.
//!
//! The root of each test crate chooses the version, by importing `h3_quinn` and `quinn`.

mod common;

mod accept;
mod accept_uni;
mod client;
mod io_errors;
mod negotiation;
mod priority;
mod received_reset;
mod reset;
mod response_headers;
mod session_close;
mod stopped;
