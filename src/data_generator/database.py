
import os
from pathlib import Path

import psycopg
from dotenv import load_dotenv


ROOT_DIR = Path(__file__).resolve().parents[2]

load_dotenv(ROOT_DIR / ".env")


def get_connection() -> psycopg.Connection:
    """Create a PostgreSQL connection."""

    return psycopg.connect(
        host=os.getenv("POSTGRES_HOST", "127.0.0.1"),
        port=int(os.getenv("POSTGRES_PORT", "5432")),
        dbname=os.environ["POSTGRES_DB"],
        user=os.environ["POSTGRES_USER"],
        password=os.environ["POSTGRES_PASSWORD"],
        connect_timeout=10,
    )


def test_connection() -> None:
    """Verify PostgreSQL connectivity."""

    with get_connection() as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT current_database(), version()"
            )

            database, version = cur.fetchone()

            print(f"Connected to: {database}")
            print(f"Version: {version}")


if __name__ == "__main__":
    test_connection()
