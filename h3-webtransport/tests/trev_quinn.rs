//! Runs the tests with the trev-quinn fork.

use ::{h3_quinn::trev_quinn as h3_quinn, trev_quinn as quinn};

const SUPPORTS_RESET_AT: bool = true;

mod suite;
