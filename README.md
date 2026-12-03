# dao.star App Template

A minimal, reproducible template for building [dao.star](https://github.com/sonwh98/datomworld) applications.

## Prerequisites

- [mise](https://mise.jdx.dev/) (manages runtime/software dependencies such as `babashka`)
- JVM (21+)
- [Clojure CLI](https://clojure.org/guides/install_clojure)

## Getting Started

1. Clone this repository:
   ```sh
   git clone <your-repo-url> my-daostar-app
   cd my-daostar-app
   ```

2. Install toolchain dependencies via `mise`:
   ```sh
   mise install
   ```

3. Build & run the application by target:
   - **JVM**: `bb build:jvm` (writes `target/app.jar`) / `bb run:jvm` (or `bb run`, or `java -jar target/app.jar`)
   - **Jolt**: `bb build:jolt` (writes `target/app-jolt`) / `bb run:jolt` (or `./target/app-jolt`)
   - **Node.js**: `bb build:node` / `bb run:node`
   - **Dart**: `bb build:dart` / `bb run:dart`

4. Run tests:
   ```sh
   bb test
   ```

5. Start a REPL:
   ```sh
   clj
   ```

## Babashka Tasks

`bb.edn` includes shared `datomworld` utilities:

- `bb jing:peer --help` — Run a standalone `dao.jing.dht` storage peer.
- `bb dql --help` — Run a Datalog query over a `dao.jing` content store.

## Project Structure

- `deps.edn` — Pins `datomworld/datomworld` from GitHub (`:deps/root "src"`) along with core dependencies (`http-kit`, `core.async`, `blake3`, `boring`).
- `mise.toml` — Pins runtime/software dependencies (`babashka`).
- `bb.edn` — Babashka tasks for building/running targets, testing, `dao.jing` peer, and `dql` queries.
- `build.clj` — `tools.build` script for building `target/app.jar`.
- `src/cljc/app/main.cljc` — Minimal cross-platform `dao.stream.http` server entrypoint.
- `test/app/main_test.clj` — Smoke test.
