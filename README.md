# dao.commerce

A stream-native artisan bakery and flexible e-commerce web application built on **`dao.star`** (`yin.vm` continuations + Datastar SSE), **`dao.stream`**, and **`dao.space` + `dao.jing`**, with **Google OAuth 2.0**, **Facebook Login**, and **Algorand Pera Wallet Connect**.

Crafted in small batches and delivered chilled to misty **Da Lat, Vietnam**—designed for artisan breads, wholesome heritage grains, pantry goods, workshops, and subscriptions.

## Features

- **Stream-Native Architecture**: Authoritative state lives in append-only `dao.stream` logs (`:catalog`, `:inventory`, `:orders`). Peer interpreters independently materialize the HTML catalog/inventory view (`dao.commerce.catalog-view`) and the `dao.space` + `dao.jing` covered B-tree index (`dao.commerce.indexer`).
- **Real Multi-Provider Login & Session Close on Logout**: Click **Login** to sign in via **Google OAuth 2.0** (Google Identity Services), **Facebook Login** (Facebook JS SDK), or **Algorand Pera Wallet Connect**. Google and Facebook access tokens are verified server-side against Google UserInfo / Facebook Graph API before establishing a session. **Login** switches to **Logout** while authenticated, and logging out clears the basket and halts/closes the `dao.star` session.
- **15-Minute Idle Auto-Logout (`yin.vm.debruijn.register`)**: Client-side auth and inactivity tracking are written in Clojure (`src/cljc/dao/commerce/client_program.cljc`), compiled to **`yin.vm.debruijn.register`** bytecode, and executed in the browser via `src/cljs/dao/commerce/browser.cljs` (`resources/public/js/dao-commerce-client.js`). Sessions automatically sign out and close after 15 minutes of inactivity.
- **Single-Button Basket Checkout**: The Basket view provides a single **Buy** button—if you are logged out it opens the Login flow; if you are logged in it completes checkout with `"Payment successful"` and clears the basket.
- **Reactive Role-Based UI (Guest vs. Customer vs. Admin)**:
  - **Guest**: Clean storefront (`Shop`, `Basket`, `Login`).
  - **Customer**: Customer banner, `Order History` navigation, `Customer` badge, and `Logout`.
  - **Admin**: Reactive **Admin Mode** banner with live metrics, `Manage Orders`, `Manage Catalog`, and `+ Add Offering` controls right in the storefront (matched against `DAO_COMMERCE_ADMIN_WALLETS` or `DAO_COMMERCE_ADMIN_EMAILS`).
- **`dao.space` + `dao.jing` Storage**: Uses `dao.jing.mem` in development/tests and `dao.space.dht` (`dao.jing.dht`) in production with Datalog queries (`dao.space.query/q`).

## Prerequisites & Running

Core runtime dependencies (`java`, `babashka`, `clojure`) are pinned in `mise.toml`:

```sh
mise install
```

### Run in Development (`dao.jing.mem`)

`resources/public/js/dao-commerce-client.js` is prebuilt in the repository, so you can start the server directly:

```sh
DAO_COMMERCE_GOOGLE_CLIENT_ID="your-google-client-id.apps.googleusercontent.com" \
DAO_COMMERCE_FACEBOOK_APP_ID="your-meta-app-id" \
DAO_COMMERCE_ADMIN_EMAILS="your-email@gmail.com" \
bb run
```

Open:
- **Storefront (Reactive Guest / Customer / Admin)**: http://localhost:3000/
- **Standalone Merchant Backend**: http://localhost:3000/admin

### Rebuild the Browser `yin.vm.debruijn.register` Client Bundle

Only needed when you modify `src/cljc/dao/commerce/client_program.cljc` or `src/cljs/dao/commerce/browser.cljs` (requires Node.js on `PATH`):

```sh
clojure -M:cljs -m shadow.cljs.devtools.cli release client
```

This compiles `src/cljs/dao/commerce/browser.cljs` + `src/cljc/dao/commerce/client_program.cljc` into `resources/public/js/dao-commerce-client.js`.

### Run in Production with `dao.space` + `dao.jing.dht` (Durable & Replicated DHT Backend)

In production, `dao.commerce` uses a durable, distributed `dao.space` backed by `dao.jing.dht`. Enable it by setting `DAO_COMMERCE_STORE_MODE=dht`.

#### 1. Single-Node Durable DHT Mode

Persists all `dao.space` index blobs and manifests under `DAO_COMMERCE_DATA_DIR` and binds a local UDP DHT node:

```sh
DAO_COMMERCE_STORE_MODE=dht \
DAO_COMMERCE_DATA_DIR=target/dao-commerce-dht \
DAO_COMMERCE_DHT_HOST=127.0.0.1 \
DAO_COMMERCE_DHT_PORT=4240 \
DAO_COMMERCE_GOOGLE_CLIENT_ID="your-google-client-id.apps.googleusercontent.com" \
DAO_COMMERCE_FACEBOOK_APP_ID="your-meta-app-id" \
bb run
```

#### 2. Multi-Peer Replicated DHT Mesh

Start standalone `dao.jing.dht` storage peers in separate terminals (run `bb jing:peer --help` for all options):

```sh
# Terminal 1 — Bootstrap storage peer 1
bb jing:peer --dir target/dht-peer-1 --bind-host 127.0.0.1 --port 4241 --publish true

# Terminal 2 — Storage peer 2 (bootstrapping off peer 1)
bb jing:peer --dir target/dht-peer-2 --bind-host 127.0.0.1 --port 4242 --peers 127.0.0.1:4241 --publish true

# Terminal 3 — Storage peer 3 (multiple bootstrap contacts for fault tolerance)
bb jing:peer --dir target/dht-peer-3 --bind-host 127.0.0.1 --port 4243 --peers 127.0.0.1:4241,127.0.0.1:4242 --publish true
```

Then start `dao.commerce` pointing at the bootstrap peers:

```sh
# Terminal 4 — dao.commerce app node
DAO_COMMERCE_STORE_MODE=dht \
DAO_COMMERCE_DATA_DIR=target/dao-commerce-dht \
DAO_COMMERCE_DHT_HOST=127.0.0.1 \
DAO_COMMERCE_DHT_PORT=4240 \
DAO_COMMERCE_PEERS="127.0.0.1:4241,127.0.0.1:4242,127.0.0.1:4243" \
bb run
```

Each stream transaction folded by `dao.commerce.indexer` publishes dirty `dao.space.index` B-tree nodes + manifest into `dao.jing`, announces the updated manifest on the DHT (`dao.space.dht/announce!`), and steps the DHT node inside the main owner loop (`dao.space.dht/step`).

#### 3. Adding More `dao.jing.dht` Peers

You can add new storage peers to a running mesh at any time without restarting existing nodes—point the new peer's `--peers` flag at one or more existing peers, and Kademlia routing discovers the rest of the mesh automatically:

```sh
# Add Peer 4 on the same machine (must use a unique --dir and --port)
bb jing:peer \
  --dir target/dht-peer-4 \
  --bind-host 127.0.0.1 \
  --port 4244 \
  --peers 127.0.0.1:4241,127.0.0.1:4242 \
  --publish true

# Or add a peer on a separate host (bind 0.0.0.0 and allow UDP traffic on --port)
bb jing:peer \
  --dir /var/lib/dao-commerce/peer-4 \
  --bind-host 0.0.0.0 \
  --port 4240 \
  --peers 10.0.1.10:4241,10.0.1.11:4242 \
  --publish true
```

Operational notes when scaling peers:
- **Unique `--dir` per process**: Each peer acquires an exclusive filesystem lock on its data directory (`content.jing`, `HEAD`, `lock`); two processes cannot share the same `--dir`.
- **UDP connectivity**: `dao.jing.dht` communicates over UDP datagrams, so ensure the configured UDP `--port` is open between peers and app nodes.
- **Redundancy & repair**: Run at least **3 independent storage peers** (ideally across separate hosts) and pass multiple comma-separated `--peers` on startup so bootstrap succeeds even if one seed peer is down. Joining a peer stores addresses routed to its region of key space, and `step` repairs missed writes automatically.
- **Graceful shutdown**: Stopping a peer with `Ctrl+C` (`SIGINT`/`SIGTERM`) closes its UDP socket and releases the directory lock cleanly.
- See [`docs/dao.jing.users-guide.md`](./docs/dao.jing.users-guide.md) for the full `dao.jing` / `dao.space.dht` operational guide.

#### 4. Inspect Stored Datoms via Datalog (`bb dql`)

Query persisted `dao.space` snapshots directly from disk using `--head HEAD` (or a specific `--address "<manifest-blake3-keyword>"`, also shown in `/admin`; run `bb dql --help` for all options):

```sh
bb dql \
  --dir target/dao-commerce-dht \
  --head HEAD \
  --query '[:find ?slug ?name :where [?e :product/slug ?slug] [?e :product/name ?name]]'
```

### Run Tests

```sh
bb test
```

## Logo Asset

Place your store logo at:

```sh
resources/public/images/dao-commerce.jpg
```

Until `dao-commerce.jpg` is placed there, the UI automatically falls back to the bundled emblem at `resources/public/images/dao-commerce-emblem.svg`.

## Configuration (Environment Variables)

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `3000` | HTTP server port |
| `HOST` | `0.0.0.0` | HTTP bind host |
| `DAO_COMMERCE_GOOGLE_CLIENT_ID` | *(unset)* | Google OAuth 2.0 Web Client ID (required for Google login) |
| `DAO_COMMERCE_FACEBOOK_APP_ID` | *(unset)* | Meta / Facebook App ID (required for Facebook login) |
| `DAO_COMMERCE_ADMIN_EMAILS` | `admin@dao.commerce` | Comma-separated emails granted reactive Admin UI on `/` |
| `DAO_COMMERCE_ADMIN_WALLETS` | *(empty)* | Comma-separated Algorand addresses granted Admin access |
| `DAO_COMMERCE_ALGO_NETWORK` | `testnet` | Algorand network (`testnet` or `mainnet`) |
| `DAO_COMMERCE_MERCHANT_WALLET` | *(placeholder TestNet address)* | Algorand wallet receiving customer payments |
| `DAO_COMMERCE_STORE_MODE` | `mem` | `mem` (`dao.jing.mem`) for dev or `dht` (`dao.space.dht`) for production |
| `DAO_COMMERCE_DATA_DIR` | `target/dao-commerce-dht` | Durable local directory in `dht` mode |
| `DAO_COMMERCE_DHT_HOST` | `127.0.0.1` | UDP bind host in `dht` mode |
| `DAO_COMMERCE_DHT_PORT` | `4240` | UDP port in `dht` mode |
| `DAO_COMMERCE_PEERS` | *(empty)* | Comma-separated `host:port` bootstrap peers in `dht` mode |
