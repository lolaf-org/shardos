# Shardos

[![build](https://github.com/lolaf-org/shardos/actions/workflows/build.yml/badge.svg)](https://github.com/lolaf-org/shardos/actions/workflows/build.yml)
[![License](https://img.shields.io/badge/license-Apache%202.0-blue.svg)](LICENSE.txt)

**Sharding for clustered Java applications.** A fixed set of shards is spread over the nodes of a cluster by its
elected leader, and every node is told which shards it owns.

Shardos is an ordinary library for Java 11 and up. It is coordinated by a leader election behind an SPI, with
[primos](https://github.com/lolaf-org/primos) as the implementation that ships, and it depends on nothing but primos
and `slf4j-api`.

## Status

In development, not yet released.

## Documentation

See the [documentation](docs/README.md).

## Licence

Apache License 2.0.
