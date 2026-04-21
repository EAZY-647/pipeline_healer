import os
import time
from http.server import BaseHTTPRequestHandler, HTTPServer

from prometheus_client import Gauge, Counter, generate_latest, CONTENT_TYPE_LATEST
from sqlalchemy import create_engine, text

# --- metrics ---
pipeline_runs_total   = Gauge("pipeline_runs_total",   "Total pipeline runs",           ["status"])
pipeline_success_rate = Gauge("pipeline_success_rate", "Pipeline success rate 0-100")
pipeline_avg_duration = Gauge("pipeline_avg_duration_seconds", "Avg successful run duration")
pipeline_last_run_ts  = Gauge("pipeline_last_run_timestamp",   "Unix ts of last run start")
coin_price            = Gauge("crypto_price_usd",      "Latest coin price in USD",      ["coin", "symbol"])
raw_rows_total        = Gauge("raw_rows_total",        "Total rows in raw.coingecko_prices")


def make_engine():
    u = os.getenv("POSTGRES_USER", "pipeline_user")
    p = os.getenv("POSTGRES_PASSWORD", "pipeline_pass")
    d = os.getenv("POSTGRES_DB", "pipeline_db")
    h = os.getenv("POSTGRES_HOST", "postgres")
    port = os.getenv("POSTGRES_PORT", "5432")
    return create_engine(f"postgresql+psycopg2://{u}:{p}@{h}:{port}/{d}")


engine = make_engine()


def collect():
    try:
        with engine.connect() as conn:
            # pipeline run counts
            rows = conn.execute(text(
                "SELECT status, COUNT(*) AS cnt FROM ops.pipeline_runs GROUP BY status"
            )).fetchall()
            for row in rows:
                pipeline_runs_total.labels(status=row.status).set(row.cnt)

            # success rate
            rate = conn.execute(text(
                "SELECT ROUND(100.0 * SUM(CASE WHEN status='success' THEN 1 ELSE 0 END)"
                " / NULLIF(COUNT(*),0), 2) FROM ops.pipeline_runs"
            )).scalar() or 0
            pipeline_success_rate.set(float(rate))

            # avg duration
            avg = conn.execute(text(
                "SELECT ROUND(AVG(duration_seconds)::numeric, 2)"
                " FROM ops.pipeline_runs WHERE status='success'"
            )).scalar() or 0
            pipeline_avg_duration.set(float(avg))

            # last run timestamp
            ts = conn.execute(text(
                "SELECT EXTRACT(EPOCH FROM MAX(started_at)) FROM ops.pipeline_runs"
            )).scalar() or 0
            pipeline_last_run_ts.set(float(ts))

            # raw row count
            count = conn.execute(text("SELECT COUNT(*) FROM raw.coingecko_prices")).scalar() or 0
            raw_rows_total.set(float(count))

            # latest coin prices
            prices = conn.execute(text(
                "SELECT coin_id, symbol, current_price FROM analytics.fct_latest_coin_prices"
            )).fetchall()
            for row in prices:
                coin_price.labels(coin=row.coin_id, symbol=row.symbol).set(float(row.current_price))

    except Exception as e:
        print(f"[exporter] collect error: {e}")


class Handler(BaseHTTPRequestHandler):
    def do_GET(self):
        if self.path == "/metrics":
            collect()
            output = generate_latest()
            self.send_response(200)
            self.send_header("Content-Type", CONTENT_TYPE_LATEST)
            self.end_headers()
            self.wfile.write(output)
        elif self.path == "/health":
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
        else:
            self.send_response(404)
            self.end_headers()

    def log_message(self, fmt, *args):
        pass  # suppress access logs


if __name__ == "__main__":
    port = int(os.getenv("EXPORTER_PORT", "8000"))
    print(f"[exporter] listening on :{port}/metrics")
    HTTPServer(("0.0.0.0", port), Handler).serve_forever()
