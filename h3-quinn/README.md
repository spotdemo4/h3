# h3-quinn

[![License: MIT](https://img.shields.io/badge/License-MIT-blue.svg)](../LICENSE)
[![CI](https://github.com/spotdemo4/h3/actions/workflows/CI.yml/badge.svg?branch=master)](https://github.com/spotdemo4/h3/actions/workflows/CI.yml)
[![Crates.io](https://img.shields.io/crates/v/trev-h3-quinn.svg)](https://crates.io/crates/trev-h3-quinn)
[![Documentation](https://docs.rs/trev-h3-quinn/badge.svg)](https://docs.rs/trev-h3-quinn)

QUIC transport implementation for [h3](https://github.com/hyperium/h3) based on [Quinn](https://github.com/quinn-rs/quinn).

This is `h3-quinn` from the [spotdemo4/h3](https://github.com/spotdemo4/h3) fork, published as `trev-h3-quinn` for use with [`trev-h3`](https://crates.io/crates/trev-h3). The library is still named `h3_quinn`.

## Overview

`h3-quinn` provides the integration between the `h3` HTTP/3 implementation and the `quinn` QUIC transport library. This creates a fully functional HTTP/3 client and server using Quinn as the underlying QUIC implementation.

## Features

- Complete implementation of the `h3` QUIC transport traits
- Full support for HTTP/3 client and server functionality
- Optional tracing support
- Optional datagram support
- Support for upstream's Quinn, with the default `quinn` feature, and for the [trev-quinn](https://crates.io/crates/trev-quinn) fork, with the `trev-quinn` feature. The fork's types are in `h3_quinn::trev_quinn`. It supports `RESET_STREAM_AT`, which WebTransport uses, and needs Rust 1.88.

## License

This project is licensed under the [MIT license](../LICENSE).

## See Also

- [h3](https://github.com/hyperium/h3) - The core HTTP/3 implementation
- [Quinn](https://github.com/quinn-rs/quinn) - The QUIC implementation used by this crate
