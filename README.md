# dao.commerce (Flourish — Baked by Generations)

An online-only artisan bakery and flexible e-commerce web application built on **`dao.star`** (Mode 1 `yin.vm` continuations + Datastar SSE) and **`dao.space` + `dao.jing`**, with **Algorand Pera Wallet Connect** for customer & merchant authentication and on-chain payment.

Crafted in Saigon and delivered chilled to misty **Da Lat, Vietnam**—designed for artisan breads, wholesome heritage grains, pantry goods, workshops, and subscriptions.

## Features

- **Responsive Da Lat & Wholesome Grain Storefront (`/`)**: Works smoothly across mobile and desktop screens with category filtering, search, item detail pages, live basket, and Da Lat delivery zone selection (`Xuan Truong`, `Ward 1`, `Ward 3`, `Tuyen Lam Lake`, `Ward 8 & 9`, `Saigon Pickup`).
- **Algorand Pera Wallet Connect Account & Checkout**: Customers connect their Pera Wallet as their account (no passwords), sign real Algorand payment transactions (`algosdk` + `@perawallet/connect`), submit orders, and track order history under **My Orders**.
- **Merchant Backend (`/admin`)**: Protected by Pera Wallet Connect login. View incoming customer orders, advance fulfillment statuses (`paid` → `baking` → `in-transit` → `delivered`), toggle visibility, and add new products or services that appear immediately on the storefront.
- **Flexible E-Commerce Catalog**: Supports breads, pastries, wholesome grains/flours, pantry goods, merchandise, and services/subscriptions.
- **`dao.space` + `dao.jing` Storage**: Uses `dao.jing.mem` in development/tests and `dao.space.dht` (`dao.jing.dht`) in production with Datalog queries (`dao.space.query/q`) and `dao.space.transact/prepare-tx`.

## Logo Asset

Place your original `flourish.jpg` logo at:

```sh
resources/public/images/flourish.jpg
```

Until `flourish.jpg` is placed there, the UI automatically falls back to the bundled doily emblem at `resources/public/images/flourish-emblem.svg`.

## Prerequisites & Running

Dependencies (`java`, `babashka`, `clojure`) are pinned in `mise.toml`:

```sh
mise install
```

### Run in Development (`dao.jing.mem`)

```sh
bb run
```

Open:
- **Storefront**: http://localhost:3000/
- **Merchant Backend**: http://localhost:3000/admin

### Run Tests

```sh
bb test
```

## Configuration (Environment Variables)

| Variable | Default | Description |
| --- | --- | --- |
| `PORT` | `3000` | HTTP server port |
| `HOST` | `0.0.0.0` | HTTP bind host |
| `FLOURISH_ALGO_NETWORK` | `testnet` | Algorand network (`testnet` or `mainnet`) |
| `FLOURISH_MERCHANT_WALLET` | *(placeholder TestNet address)* | Algorand wallet receiving customer payments |
| `FLOURISH_ADMIN_WALLETS` | *(empty = dev open)* | Comma-separated Algorand addresses allowed into `/admin` |
| `FLOURISH_STORE_MODE` | `mem` | `mem` (`dao.jing.mem`) for dev or `dht` (`dao.space.dht`) for production |
| `FLOURISH_DATA_DIR` | `target/flourish-dht` | Durable local directory in `dht` mode |
| `FLOURISH_DHT_PORT` | `4240` | UDP port in `dht` mode |
| `FLOURISH_PEERS` | *(empty)* | Comma-separated `host:port` bootstrap peers in `dht` mode |
