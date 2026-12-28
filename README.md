# Atto Proxy Workers

Out-of-process, cross-language actor worker SDKs (C++, Go, Java, Scala, Erlang, and Rust), framed IPC transports (`stdio`, `unix-socket`, `tcp`, `shared-memory`), and fenced listener delivery references. See [`protocol/specification/v1.md`](protocol/specification/v1.md) and [`protocol/schemas/envelope-v1.json`](protocol/schemas/envelope-v1.json). Experimental scaffold; not runtime-qualified.

## Relationship to the Atto foreign-actor and ABI stack

`atto-proxy-workers` is the **out-of-process IPC execution substrate** (`ATTO_ACTOR_PROXY_V1`) of AttoLang's foreign-actor stack. These repositories stay separate by isolation boundary and layer:

| Repository | Boundary & mechanism | Extension / spec anchor | When to use |
| --- | --- | --- | --- |
| **[atto-proxy-workers](https://github.com/atto-lang/atto-proxy-workers)** (this repo) | Out-of-process worker IPC (`u32be` framed envelopes over `stdio`, `unix-socket`, `tcp`, `shared-memory`) + fenced listener leases | `ATTO_ACTOR_PROXY_V1` · [polyglot-actor-guest-contract-v1](https://github.com/atto-lang/atto-spec/blob/main/architecture/polyglot-actor-guest-contract-v1.md) | Foreign-language actors needing OS process isolation, independent CPU/memory confinement (cgroups/rlimits), crash containment, or sidecar deployment |
| **[atto-polyglot-actors](https://github.com/atto-lang/atto-polyglot-actors)** | In-process C11 turn core (`<atto/actor.h>`) + pull-based FFI bindings (Python, Node.js, Ruby, Java, Rust, .NET, PHP, Erlang, Go) | `ATTO_ACTOR_POLYGLOT_V1` · [actor-language-host-abi-v1](https://github.com/atto-lang/atto-spec/blob/main/language/actor-language-host-abi-v1.md) | Co-located trusted foreign-language actors running inside the host process with `Offset32` copy-only actor heaps and zero IPC hops |
| **[atto-actor-abi.c](https://github.com/atto-lang/atto-actor-abi.c)** | Stateless C17 descriptor & compatibility library (`<atto/actor_abi.h>`) | [actor-extension-negotiation-v1](https://github.com/atto-lang/atto-spec/blob/main/language/actor-extension-negotiation-v1.md) | Shared 56-byte actor image prefix, 152-byte loader manifest, 10-bit capability negotiation (`POLYGLOT_V1`, `PROXY_V1`, `HOTLOAD_V1`, `DURABLE_V1`), upgrade checks, and fenced durable-turn proposal checks |
| **[atto-native-hotload.c](https://github.com/atto-lang/atto-native-hotload.c)** | Native dynamic loader (`<atto_image.h>`) | `ATTO_ACTOR_HOTLOAD_V1` · [actor-deployment-api-v1](https://github.com/atto-lang/atto-spec/blob/main/architecture/actor-deployment-api-v1.md) | Native shared-library loading and code-generation lease lifetimes |
| **[atto-spec](https://github.com/atto-lang/atto-spec)** | Normative & candidate specifications | [ffi-boundary-v1](https://github.com/atto-lang/atto-spec/blob/main/language/ffi-boundary-v1.md), [actor-persistence-v1](https://github.com/atto-lang/atto-spec/blob/main/language/actor-persistence-v1.md) | Language-wide actor, ownership, supervision, capability, and durability semantics |

## Repository layout

- `protocol/` — Draft wire framing ([`specification/v1.md`](protocol/specification/v1.md)), JSON envelope schema ([`schemas/envelope-v1.json`](protocol/schemas/envelope-v1.json)), and versioning policy.
- `transport/` — Transport profile notes for `stdio`, `unix-socket`, `tcp`, and `shared-memory`.
- `sdk/` — Per-language framing and worker session scaffolds (`cpp`, `erlang`, `golang`, `java`, `rust`, `scala`).
- `reference/listener/` — Bounded durable listener lease and fenced delivery models.
- `conformance/` — Framing vectors, negative tests, and formal session/credit/lease models.
