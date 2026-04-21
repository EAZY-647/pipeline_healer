import argparse
import os
from datetime import datetime, timezone

from sqlalchemy import create_engine, text


def engine_from_env():
    user = os.getenv("POSTGRES_USER", "pipeline_user")
    password = os.getenv("POSTGRES_PASSWORD", "pipeline_pass")
    db_name = os.getenv("POSTGRES_DB", "pipeline_db")
    host = os.getenv("POSTGRES_HOST", "postgres")
    port = int(os.getenv("POSTGRES_PORT", "5432"))
    conn_str = f"postgresql+psycopg2://{user}:{password}@{host}:{port}/{db_name}"
    return create_engine(conn_str)


def inject_null_spike(engine):
    sql = text(
        """
        INSERT INTO raw.coingecko_prices
            (coin_id, symbol, name, current_price, market_cap, fetched_at)
        VALUES
            ('bitcoin', 'btc', 'Bitcoin', 0, 0, :fetched_at)
        """
    )
    with engine.begin() as conn:
        conn.execute(sql, {"fetched_at": datetime.now(timezone.utc)})


def inject_duplicate_like(engine):
    sql = text(
        """
        INSERT INTO raw.coingecko_prices
            (coin_id, symbol, name, current_price, market_cap, fetched_at)
        SELECT coin_id, symbol, name, current_price, market_cap, fetched_at
        FROM raw.coingecko_prices
        ORDER BY id DESC
        LIMIT 1
        """
    )
    with engine.begin() as conn:
        conn.execute(sql)


def inject_schema_drift(engine):
    sql = text("ALTER TABLE raw.coingecko_prices RENAME COLUMN current_price TO current_price_broken;")
    with engine.begin() as conn:
        conn.execute(sql)


def rollback_schema_drift(engine):
    sql = text("ALTER TABLE raw.coingecko_prices RENAME COLUMN current_price_broken TO current_price;")
    with engine.begin() as conn:
        conn.execute(sql)


def main():
    parser = argparse.ArgumentParser(description="Inject controlled pipeline failures for demo.")
    parser.add_argument(
        "mode",
        choices=["null_spike", "duplicate_row", "schema_drift", "rollback_schema_drift"],
        help="Failure mode to inject.",
    )
    args = parser.parse_args()

    engine = engine_from_env()

    if args.mode == "null_spike":
        inject_null_spike(engine)
        print("Injected: null_spike (zero-like bad row)")
    elif args.mode == "duplicate_row":
        inject_duplicate_like(engine)
        print("Injected: duplicate_row")
    elif args.mode == "schema_drift":
        inject_schema_drift(engine)
        print("Injected: schema_drift (renamed current_price column)")
    elif args.mode == "rollback_schema_drift":
        rollback_schema_drift(engine)
        print("Rolled back schema drift")


if __name__ == "__main__":
    main()
