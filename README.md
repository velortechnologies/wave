# Velor Wave

<img src="logo.png" width="100" alt="Velor Wave" />

## What is Velor Wave

[Velor Wave](https://velortechnologies.com/tech/wave/) is a real-time message broker for Linux that brings PSRT and
MQTT together in a single topic space. A sensor can publish over MQTT
and a controller can subscribe over PSRT, or vice versa. No bridge needed.

Written in Rust, Wave combines low-latency delivery with a small memory
footprint for embedded systems. In our Linux benchmark, Wave used just
124 MiB of resident memory with 100,000 active subscriptions and 50 KB
messages.

[![Velor Wave dashboard showing live MQTT traffic and queue statistics](docs/dashboard.png)](https://github.com/velortechnologies/wave/raw/refs/heads/main/docs/dashboard.png)

## What is PSRT

PSRT is a publish/subscribe protocol for real-time industrial telemetry.
It's designed to keep latency low, even when bandwidth is limited or
messages carry large payloads.

PSRT brokers use tree-based topic matching to route messages efficiently
across hundreds of thousands of subscriptions.

## Technical documentation

[Velor Wave documentation](https://atlas.velor.is/wave/)

[Run waved as an EVA ICS 4 service](https://atlas.velor.is/wave/eva_embedded.html)

## Enterprise edition

[Wave Enterprise demo licenses](enterprise-keys/)

For the fully functional Enterprise edition, contact [Velor
Technologies](https://velortechnologies.com).

## About the authors

[Velor Technologies](https://velortechnologies.com/) is a Texas-based
engineering company specialising in IoT, robotics and AI.

We build systems for power plants, factories and urban infrastructure.
Our largest deployments connect over a million sensors and controlled
devices, and that number keeps growing.
