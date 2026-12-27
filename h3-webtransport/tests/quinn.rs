//! Runs the tests with upstream's Quinn.

use ::{h3_quinn, quinn};

const SUPPORTS_RESET_AT: bool = false;

mod suite;
