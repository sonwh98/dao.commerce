# dao.commerce

A stream-native artisan bakery and flexible e-commerce web application built on **`dao.star`** (`yin.vm` continuations + Datastar SSE), **`dao.stream`**, and **`dao.space` + `dao.jing`**, with **Google OAuth 2.0**, **Facebook Login**, and **Algorand Pera Wallet Connect**.

Crafted in Saigon and delivered chilled to misty **Da Lat, Vietnam**—designed for artisan breads, wholesome heritage grains, pantry goods, workshops, and subscriptions.

## Features

- **Stream-Native Architecture**: Authoritative state lives in append-only `dao.stream` logs (`:catalog`, `:inventory`, `:orders`). Peer interpreters independently materialize the HTML catalog/inventory view (`dao.commerce.catalog-view`) and the `dao.space` + `dao.jing` covered B-tree index (`dao.commerce.indexer`).
- **Real Multi-Provider Login & Logout**: Click **Login** to sign in via **Google OAuth 2.0** (Google Identity Services), **Facebook Login** (Facebook JS SDK), or **Algorand Pera Wallet Connect**. Google and Facebook access tokens are verified server-side against Google UserInfo / Facebook Graph API before establishing a session. **Login** switches to **Logout** while authenticated.
- **15-Minute Idle Auto-Logout (`yin.vm.debruijn.register`)**: Client-side auth and inactivity tracking are written in Clojure (`src/cljc/dao/commerce/client_program.cljc`), compiled to **`yin.vm.debruijn.register`** bytecode, and executed in the browser via `src/cljs/dao/commerce/browser.cljs` (`resources/public/js/dao-commerce-client.js`). Sessions automatically sign out after 15 minutes of inactivity.
- **Reactive Role-Based UI (Guest vs. Customer vs. Admin)**:
  - **Guest**: Clean storefront (`Shop`, `Basket`, `Login`).
  - **Customer**: Customer banner, `Order History` navigation, `Customer` badge, and `Logout`.
  - **Admin**: Reactive **Admin Mode** banner with live metrics, `Manage Orders`, `Manage Catalog`, and `+ Add Offering` controls right in the storefront (matched against `DAO_COMMERCE_ADMIN_WALLETS` or `DAO_COMMERCE_ADMIN_EMAILS`).
- **`dao.space` + `dao.jing` Storage**: Uses `dao.jing.mem` in development/tests and `dao.space.dht` (`dao.jing.dht`) in production with Datalog queries (`dao.space.query/q`).

## Logo Asset

Place your store logo at:

```sh
resources/public/images/dao-commerce.jpg
```

Until `dao-commerce.jpg` is placed there, the UI automatically falls back to the bundled emblem at `resources/public/images/dao-commerce-emblem.svg`.

## Prerequisites & Running

Dependencies (`java`, `babashka`, `clojure`) are pinned in `mise.toml`:

```sh
mise install
```

### Build the Browser `yin.vm.debruijn.register` Client Bundle

```s
clojure -M:cljs -m shadow.cljs.devtools.cli release client
```

This compiles `src/cljs/dao/commerce/browser.cljs` + `src/cljc/dao/commerce/client_program.cljc` into `resources/public/js/dao-commerce-client.js`.

### Run in Development (`dao.jing.mem`)

```sh
DAO_COMMERCE_GOOGLE_CLIENT_ID="your-google-client-id.apps.googleusercontent.com" \
DAO_COMMERCE_FACEBOOK_APP_ID="your-meta-app-id" \
bb run
```

Open:
- **Storefront (Reactive Guest / Customer / Admin)**: http://localhost:3000/
- **Standalone Merchant Backend**: http://localhost:3000/admin

### Run Tests

```sh
bb test
```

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
| `DAO_COMMERCE_DHT_PORT` | `4240` | UDP port in `dht` mode |
| `DAO_COMMERCE_PEERS` | *(empty)* | Comma-separated `host:port` bootstrap peers in `dht` mode |
