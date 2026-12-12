# Lara Webhook

FastAPI receives signed WooCommerce order webhooks, queues them in RabbitMQ through Celery, and a worker creates the corresponding Rahkaran invoice. After Rahkaran confirms success, the worker changes the matching legacy WooCommerce order status in `wp_posts` to `wc-completed`.

The service maps existing tables only. It never creates or migrates database tables.

## Configure

1. Copy `.env.example` to `.env` and set the real Rahkaran credentials, webhook secret, RabbitMQ connection fields, and MySQL connection fields.
2. The MySQL account needs `SELECT` on `wp_posts` and `UPDATE` on `wp_posts.post_status`. No schema privileges are needed.
3. Point `DB_HOST`/`DB_NAME` at the database that must receive the status update. A static backup only updates that local copy; it does not change the live store.
4. Make the FastAPI endpoint reachable from WooCommerce over HTTPS. In WooCommerce, create an order-created and/or order-updated webhook for `/webhooks/woocommerce/orders` and use the same secret as `WOOCOMMERCE_WEBHOOK_SECRET`.
5. Set `RABBITMQ_VHOST` to a vhost that exists and is accessible to `RABBITMQ_USERNAME`.

When the app runs in a container but MySQL or RabbitMQ runs on the Windows host, set the corresponding host to `host.docker.internal`. If all services share a Docker network, use their service/container DNS names instead.

## Run locally

```powershell
py -3.12 -m venv .venv
.\.venv\Scripts\Activate.ps1
python -m pip install -e .
uvicorn app.main:app --reload --host 127.0.0.1 --port 8001
```

In another terminal, start the worker (Windows uses Celery's `solo` pool):

```powershell
.\.venv\Scripts\Activate.ps1
celery -A app.tasks.celery_app:celery_app worker --loglevel=INFO --pool=solo
```

## Current order mapping

The worker reads the WooCommerce order JSON from the webhook. It finds or creates the Rahkaran customer using the billing phone, resolves products by WooCommerce SKU, asks Rahkaran to calculate the invoice policy, and saves through the existing ESales invoice endpoint. The price multiplier defaults to `10`, matching the current Lara Laravel integration; change it if the store's configured currency requires another conversion.

If a line has no SKU, a Rahkaran product/unit cannot be found, the order is absent from `wp_posts`, or Rahkaran's calculated total differs from the WooCommerce total beyond the configured tolerance, the worker fails and leaves the WooCommerce status unchanged. Shipping/tax reconciliation and the full set of special coupon/voucher rules from the Laravel integration still need porting.

Idempotency is not implemented yet. RabbitMQ/Celery can redeliver a task after a worker interruption, so a Rahkaran invoice could be created twice if the interruption happens after invoice creation but before the WordPress status update. Do not use this for live orders until an idempotency key/check is added.

Direct SQL status updates bypass WordPress/WooCommerce status-change hooks. The worker currently changes only `wp_posts.post_status` as requested.
## Rahkaran stock and price sync

`app/services/stock_sync.py` keeps WooCommerce stock and prices in line with Rahkaran, using Rahkaran's ESales services. The `lara_sync` Compose service runs it: a Celery worker on the `rahkaran_sync` queue with an embedded beat, separate from the order worker. It does not read or change orders.

- **stock** (every `SYNC_STOCK_INTERVAL_SECONDS`, default 180): for every published product/variation with a SKU and managed stock, reads ESales `/remainings` for the stores in `SYNC_STOCK_STORE_IDS` (default `27,18`: Doman + Sana) and sets stock to their sum (never below 0). Failed lookups are skipped, never zeroed.
- **catalog** (every `SYNC_CATALOG_INTERVAL_SECONDS`, default 900): reads all Rahkaran products (`GetProducts`, pages fetched in parallel over the Rahkaran sessions) and caches barcode → productId in Redis (`REDIS_URL`, the `redis` Compose service), so the map survives container restarts. SKUs missing from `GetProducts` are looked up by barcode once and the answer (found or not) is cached too (`app/services/sync_cache.py`). If Redis is down the sync still runs, just without the cache. Each catalog report has per-stage `timings`. With `SYNC_PRICES=true` it reads ESales `/price` for retail shop `SYNC_RETAIL_SHOP_ID` (default 4) and sets `regular_price = consumerFee ÷ RAHKARAN_AMOUNT_MULTIPLIER` (VAT already included, 9% or 10% per product). When Rahkaran returns a `discount`, `sale_price = netOfFee × consumerFee ÷ fee ÷ multiplier` (the product's own VAT ratio); otherwise the sale price is cleared (`SYNC_SALE_PRICES=false` leaves sale prices alone). Every difference is applied, however large.

The site SKU is the Rahkaran barcode. Requests go 100 products at a time (`SYNC_BATCH_SIZE`); Rahkaran handles one request per session at a time, so the sync logs in `SYNC_RAHKARAN_SESSIONS` sessions and spreads the batches over them.

Manual runs: `POST /sync/rahkaran/{stock|catalog|all}` queues a run next to the schedule (it waits up to `SYNC_MANUAL_WAIT_SECONDS` for a scheduled run of the same job to finish), and `GET /sync/rahkaran/status` shows whether each job is running and its last report. Both need the `X-Sync-Token` header to match `SYNC_TRIGGER_TOKEN` (empty disables them).

With `SYNC_RESERVE_OPEN_ORDERS=true` (default off) the stock job subtracts what open site orders took from stock (each line's `_reduced_stock`, orders in `SYNC_OPEN_ORDER_STATUSES`, default `wc-processing,wc-on-hold`, no older than `SYNC_OPEN_ORDER_MAX_AGE_DAYS`, default 30): Lara orders are invoiced in Rahkaran only when completed, so until then Rahkaran still counts those units. Orders are only read, never changed.

Writes go straight into the WordPress database with SQLAlchemy, through the table mappings in `app/models/wordpress.py` (no raw SQL; the mappings never create tables) (`app/services/wc_db_writer.py`): `UPDATE ... CASE` per column, one transaction per 500 products. It sets `_stock`, `_stock_status`, `_regular_price`, `_sale_price`, `_price` in `wp_postmeta`, the `wp_wc_product_meta_lookup` row, the `product_visibility` `outofstock` term, and recomputes variable parents (and deletes their `wc_var_prices` transients). Nothing is written unless `SYNC_APPLY=true`; price sync also needs `SYNC_PRICES=true`. `SYNC_ENABLED=false` turns the sync off entirely: scheduled and manual runs are skipped without touching Rahkaran or the database. Each run logs a report and stores the last report per job in Redis (what `/sync/rahkaran/status` and the metrics read), with a copy in `SYNC_STATE_DIR/last_<job>.json`. Report times use `APP_TIMEZONE` (default `Asia/Tehran`).

Run one job by hand (dry-run unless `--apply`):

```powershell
docker compose --env-file .\Lara_webhook\.env run --rm lara_sync python -m app.services.stock_sync stock
```

## Health and metrics

- `GET /health` checks MySQL and Redis and returns `200 {"status": "ok", ...}` or `503`. Used by the monitoring probe on `https://api.new.larastores.ir/health`.
- With `METRICS_PORT` set (Compose sets `9101`), the API process serves Prometheus metrics on that port, inside the Docker network only: `lara_http_requests_total` and `lara_http_request_duration_seconds` per route template, and `lara_sync_*` from the last sync reports in Redis. Code: `app/core/metrics.py`. The monitoring stack is in the parent repository's `monitoring/` folder.

## Docker Compose from the parent directory

From `D:\workspace\Lara`, copy `.env.example` to `.env` inside `Lara_webhook`, set the passwords, then run:

```powershell
docker compose --env-file .\Lara_webhook\.env up -d --build
```

The API is available locally at `http://127.0.0.1:8001`, MySQL at `127.0.0.1:3307`, RabbitMQ at `127.0.0.1:5673`, and the RabbitMQ management UI at `http://127.0.0.1:15673`. Restore `h415632_larastores.sql` manually into the database named by `DB_NAME`; Compose does not import the dump automatically. MySQL and RabbitMQ data persist in named volumes.

