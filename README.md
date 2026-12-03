# Lara Webhook

FastAPI service foundation for synchronizing WooCommerce orders with Rahkaran.

## Local development

1. Copy `.env.example` to `.env`. Set `DATABASE_URL` to the local MySQL database containing the existing WordPress backup, and configure the Rahkaran credentials.
2. Do not create or migrate database tables. The service uses the existing WordPress tables.
3. Install and run:

   ```powershell
   py -3.12 -m venv .venv
   .\.venv\Scripts\Activate.ps1
   python -m pip install -e ".[dev]"
   uvicorn app.main:app --reload --host 127.0.0.1 --port 8001
   ```

The API routes and Celery worker are not wired up yet.
