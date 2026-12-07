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

`app/services/stock_sync.py` keeps WooCommerce stock (and optionally regular prices) in line with Rahkaran. The `lara_sync` Compose service runs it: a Celery worker on the `rahkaran_sync` queue with an embedded beat, separate from the order worker.

- **stock** (every `SYNC_STOCK_INTERVAL_SECONDS`, default 180): for every published product/variation with a SKU and managed stock, reads `GetRemainingQuantityInfo` and sums the stores in `SYNC_STOCK_STORE_IDS` (default `RAHKARAN_INVENTORY_ID`). Negative quantities count as 0; failed lookups are skipped, never zeroed. About 75 s for ~6,000 products.
- **catalog** (every `SYNC_CATALOG_INTERVAL_SECONDS`, default 900): reads all Rahkaran products (`GetProducts`), caches barcode → productId in `SYNC_STATE_DIR`, and with `SYNC_PRICES=true` sets `regular_price = fee × (1 + VAT) ÷ RAHKARAN_AMOUNT_MULTIPLIER`. Rahkaran applies 9% or 10% VAT per product and the result is a round number, but the API does not expose the rate, so each rate in `SYNC_VAT_RATES` is tried and the one landing on a step in `SYNC_PRICE_ROUND_RIAL` is used (see `site_price`). Products where no rate gives a round price are reported, not changed. Changes larger than `SYNC_MAX_PRICE_CHANGE_RATIO` are skipped and reported. Sale prices are never touched.

The site SKU is the Rahkaran barcode. Rahkaran handles one request per session at a time, so the sync logs in `SYNC_RAHKARAN_SESSIONS` sessions and spreads the requests over them.

Writes go through the WooCommerce REST API (batch endpoints) so WooCommerce updates stock status and its caches. Nothing is written unless `SYNC_APPLY=true` and `WOOCOMMERCE_CONSUMER_KEY`/`WOOCOMMERCE_CONSUMER_SECRET` are set (WooCommerce → Settings → Advanced → REST API, Read/Write). Each run logs a report and writes it to `SYNC_STATE_DIR/last_<job>.json`.

Run one job by hand (dry-run unless `--apply`):

```powershell
docker compose --env-file .\Lara_webhook\.env run --rm lara_sync python -m app.services.stock_sync stock
```

Price sync is off by default (`SYNC_PRICES=false`). Prices are read with the cashier register configured by `RAHKARAN_MACHINE_NAME`; a dry-run on live data left 49 differing prices, 15 changes over 50% and 10 products with no round price.

## Docker Compose from the parent directory

From `D:\workspace\Lara`, copy `.env.example` to `.env` inside `Lara_webhook`, set the passwords, then run:

```powershell
docker compose --env-file .\Lara_webhook\.env up -d --build
```

The API is available locally at `http://127.0.0.1:8001`, MySQL at `127.0.0.1:3307`, RabbitMQ at `127.0.0.1:5673`, and the RabbitMQ management UI at `http://127.0.0.1:15673`. Restore `h415632_larastores.sql` manually into the database named by `DB_NAME`; Compose does not import the dump automatically. MySQL and RabbitMQ data persist in named volumes.

