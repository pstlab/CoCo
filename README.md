# CoCo: Combined Deduction and Abduction Reasoner

[![Crates.io](https://img.shields.io/crates/v/coco-reasoner.svg)](https://crates.io/crates/coco-reasoner)
[![Docs.rs](https://docs.rs/coco-reasoner/badge.svg)](https://docs.rs/coco-reasoner)
[![Rust](https://img.shields.io/badge/Rust-1.95+-orange?logo=rust)](https://www.rust-lang.org/)
[![License: MIT](https://img.shields.io/badge/License-MIT-green.svg)](LICENSE)
![Build Status](https://github.com/pstlab/CoCo/actions/workflows/rust.yml/badge.svg)
[![codecov](https://codecov.io/gh/pstlab/CoCo/branch/main/graph/badge.svg)](https://codecov.io/gh/pstlab/CoCo)

**CoCo** (*Combined deduCtiOn and abduCtiOn*) is a dual-process cognitive architecture written in Rust. It embeds a CLIPS v6.4.2 rule engine behind an asynchronous actor interface and pairs it with typed domain modeling, MongoDB persistence, and extensible reasoning modules for dynamic environments.

## Highlights

- **Embedded CLIPS 6.4.2 engine:** Runs inside a dedicated Tokio blocking actor with async handles and an event stream (`KnowledgeBaseEvent`)—no manual CLIPS installation required.
- **Typed domain model:** Class hierarchies with multiple inheritance, static properties, and timestamped dynamic properties (scalars, enums, object references, and arrays).
- **Bidirectional rule execution:** Rules mutate object state directly via the built-in `set-values` UDF while keeping Rust state, persistence, and subscribers synchronized.
- **Extensible modules:** Register custom CLIPS constructs, user-defined functions (UDFs), and non-persisted ephemeral facts (upserted or one-shot pulsed) for external integrations such as timers, sensors, or LLMs.
- **Ready-to-deploy server:** Optional `server` feature providing an HTTP/WebSocket API, JWT authentication, and MongoDB storage, designed to pair with `@pstlab/coco` and `@pstlab/coco-ui`.

## Prerequisites

CLIPS 6.4.2 is compiled and linked automatically during `cargo build` via `clips-rs`. You only need:

- **Rust 1.95+** (Edition 2024)
- **C toolchain & `libclang`** (for building and binding the embedded CLIPS C core), e.g. on Debian/Ubuntu:
  ```bash
  sudo apt-get install build-essential libclang-dev
  ```
- **MongoDB** (required when running with the `server` feature / persistence)

## Installation

Add `coco-reasoner` to your `Cargo.toml`:

```toml
[dependencies]
coco-reasoner = "0.3"
# Or, to include the HTTP/WebSocket server, MongoDB storage, and JWT auth:
# coco-reasoner = { version = "0.3", features = ["server"] }
```

## Quick Start

Start a MongoDB instance, configure the environment variables below, and launch the server:

```bash
cargo run --features server
```

By default, the server listens on `http://0.0.0.0:3000`.

### Configuration

When using the built-in MongoDB and authentication helpers (`from_env()`), the following environment variables are supported:

| Variable | Default | Description |
|---|---|---|
| `COCO_DB_URI` | `mongodb://<HOST>:<PORT>/<NAME>` | Full MongoDB URI for the knowledge base (overrides host/port) |
| `COCO_DB_HOST` | `localhost` | Knowledge base MongoDB host |
| `COCO_DB_PORT` | `27017` | Knowledge base MongoDB port |
| `COCO_DB_NAME` | `coco` | Knowledge base database name |
| `USERS_DB_URI` | `mongodb://<HOST>:<PORT>/<NAME>` | Full MongoDB URI for user accounts (overrides host/port) |
| `USERS_DB_HOST` | `localhost` | Users MongoDB host |
| `USERS_DB_PORT` | `27017` | Users MongoDB port |
| `USERS_DB_NAME` | `coco_users` | Users database name |
| `INITIAL_ADMIN_USERNAME` | `admin` | Bootstrap administrator username |
| `INITIAL_ADMIN_PASSWORD` | `admin` | Bootstrap administrator password (change in production) |
| `JWT_SECRET` | `default_secret` | Secret used to sign JWT tokens (set a strong secret in production) |
| `JWT_ACCESS_TTL_SECONDS` | `900` | Access token lifetime in seconds (15 min) |
| `JWT_REFRESH_TTL_SECONDS` | `604800` | Refresh token lifetime in seconds (7 days) |

## CLIPS Fact Mapping & `set-values` UDF

Every registered class and property compiles into CLIPS `deftemplate` definitions:

```clips
; Class membership (asserted for the object's classes and all ancestors)
(deftemplate <Class> (slot id (type SYMBOL)))

; Static property
(deftemplate <Class>_<prop> (slot id (type SYMBOL)) (slot|multislot value ...))

; Dynamic property (time stored as Unix epoch milliseconds)
(deftemplate <Class>_<prop> (slot id (type SYMBOL)) (slot|multislot value ...) (slot time (type INTEGER)))
```

Scalar nulls map to `nil`, array nulls map to empty multifields, and booleans map to `TRUE` / `FALSE`.

Rules can update object properties through the built-in `set-values` UDF, optionally propagating an explicit millisecond timestamp:

```clips
(set-values <object-id> [<timestamp-ms>] <prop1> <val1> [<prop2> <val2> ...])
```

## Examples

### 1. Class definition (JSON)

```json
{
  "name": "Person",
  "parents": ["Agent"],
  "static_properties": {
    "name": { "type": "string", "default": "Unknown" },
    "age": { "type": "int", "default": 30, "min": 0, "max": 150 }
  },
  "dynamic_properties": {
    "mood": {
      "type": "symbol",
      "allowed_values": ["happy", "neutral", "sad"],
      "default": "neutral"
    }
  }
}
```

### 2. Object definition (JSON)

```json
{
  "id": "alice",
  "classes": ["Person"],
  "properties": {
    "name": "Alice",
    "age": 28
  }
}
```

### 3. Rule definition (CLIPS / JSON)

Each rule construct defines a single `defrule`:

```clips
(defrule trigger-cooling
    (Sensor_temperature (id ?id) (value ?t&:(> ?t 28.0)) (time ?ts))
    =>
    (set-values ?id ?ts cooling TRUE)
)
```

As a JSON payload:

```json
{
  "name": "trigger-cooling",
  "content": "(defrule trigger-cooling (Sensor_temperature (id ?id) (value ?t&:(> ?t 28.0)) (time ?ts)) => (set-values ?id ?ts cooling TRUE))"
}
```

### 4. Minimal Rust usage

```rust
use coco::{
    kb::{KnowledgeBase, KnowledgeBaseError},
    model::{CoCoClass, CoCoProperty, CoCoPropertyKind},
};
use std::collections::HashMap;

async fn setup_kb() -> Result<(), KnowledgeBaseError> {
    let (kb, _events) = KnowledgeBase::new();

    kb.create_class(CoCoClass {
        name: "Sensor".to_owned(),
        description: None,
        parents: None,
        static_properties: None,
        dynamic_properties: Some(HashMap::from([(
            "temperature".to_owned(),
            CoCoProperty {
                description: None,
                kind: CoCoPropertyKind::Float { default: None, min: None, max: None },
            },
        )])),
    })
    .await?;

    Ok(())
}
```

## Contributing

Contributions are welcome! Please open an issue for bugs or feature requests, or submit a pull request.

## License

CoCo is licensed under the MIT License. See [LICENSE](LICENSE) for details.