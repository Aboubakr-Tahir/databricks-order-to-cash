
import json
import logging
from datetime import datetime, timezone
from pathlib import Path
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq
import yaml

from psycopg import sql
from psycopg.rows import dict_row

from src.data_generator.database import get_connection


ROOT_DIR = Path(__file__).resolve().parents[2]

with open(ROOT_DIR / "configs/ingestion.yaml") as file:
    CONFIG = yaml.safe_load(file)

LANDING_DIR = ROOT_DIR / CONFIG["landing"]["local_path"]

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s | %(levelname)s | %(message)s",
)

logger = logging.getLogger(__name__)


def get_arrow_schema(conn, schema, table):
    """Map PostgreSQL column types to Arrow types."""

    query = """
        SELECT
            column_name,
            data_type,
            numeric_precision,
            numeric_scale,
            is_nullable
        FROM information_schema.columns
        WHERE table_schema = %s
          AND table_name = %s
        ORDER BY ordinal_position
    """

    fields = []

    with conn.cursor(row_factory=dict_row) as cur:
        cur.execute(query, (schema, table))

        for column in cur.fetchall():

            dtype = column["data_type"]

            if dtype in (
                "character varying",
                "character",
                "text",
            ):
                arrow_type = pa.string()

            elif dtype == "integer":
                arrow_type = pa.int32()

            elif dtype == "bigint":
                arrow_type = pa.int64()

            elif dtype == "smallint":
                arrow_type = pa.int16()

            elif dtype == "numeric":
                arrow_type = pa.decimal128(
                    column["numeric_precision"],
                    column["numeric_scale"],
                )

            elif dtype == "date":
                arrow_type = pa.date32()

            elif dtype == "timestamp with time zone":
                arrow_type = pa.timestamp("us", tz="UTC")

            elif dtype == "timestamp without time zone":
                arrow_type = pa.timestamp("us")

            elif dtype == "boolean":
                arrow_type = pa.bool_()

            else:
                raise ValueError(
                    f"Unsupported PostgreSQL type: {dtype}"
                )

            fields.append(
                pa.field(
                    column["column_name"],
                    arrow_type,
                    nullable=column["is_nullable"] == "YES",
                )
            )

    if not fields:
        raise RuntimeError(
            f"No columns found for {schema}.{table}"
        )

    return pa.schema(fields)


def extract_table(conn, table_config, batch_dir):

    schema = table_config["schema"]
    table = table_config["table"]
    primary_key = table_config["primary_key"]
    watermark = table_config["watermark"]

    source_name = f"{schema}.{table}"
    target_name = f"{schema}_{table}"

    logger.info("Extracting %s", source_name)

    arrow_schema = get_arrow_schema(
        conn, schema, table
    )

    with conn.cursor(row_factory=dict_row) as cur:

        cur.execute(
            sql.SQL("""
                SELECT COUNT(*) AS row_count,
                       MAX({}) AS max_watermark
                FROM {}
            """).format(
                sql.Identifier(watermark),
                sql.Identifier(schema, table),
            )
        )

        source_stats = cur.fetchone()

        cur.execute(
            sql.SQL(
                "SELECT * FROM {} ORDER BY {}"
            ).format(
                sql.Identifier(schema, table),
                sql.Identifier(primary_key),
            )
        )

        records = cur.fetchall()

    arrow_table = pa.Table.from_pylist(
        records,
        schema=arrow_schema,
    )

    file_path = batch_dir / f"{target_name}.parquet"

    pq.write_table(
        arrow_table,
        file_path,
        compression="snappy",
    )

    parquet_count = pq.ParquetFile(
        file_path
    ).metadata.num_rows

    source_count = source_stats["row_count"]

    if source_count != parquet_count:
        raise RuntimeError(
            f"Reconciliation failed for {source_name}: "
            f"{source_count} != {parquet_count}"
        )

    logger.info(
        "%s | source=%s | parquet=%s | size=%.2f KB",
        source_name,
        source_count,
        parquet_count,
        file_path.stat().st_size / 1024,
    )

    max_watermark = source_stats["max_watermark"]

    return {
        "source_table": source_name,
        "target_table": target_name,
        "primary_key": primary_key,
        "watermark_column": watermark,
        "max_watermark": (
            max_watermark.isoformat()
            if max_watermark else None
        ),
        "file_name": file_path.name,
        "source_count": source_count,
        "parquet_count": parquet_count,
        "file_size_bytes": file_path.stat().st_size,
        "status": "SUCCESS",
    }


def main():

    started_at = datetime.now(timezone.utc)

    batch_id = (
        started_at.strftime("%Y%m%dT%H%M%SZ")
        + "_"
        + uuid4().hex[:8]
    )

    batch_dir = LANDING_DIR / "full" / batch_id
    batch_dir.mkdir(parents=True, exist_ok=False)

    manifest = {
        "batch_id": batch_id,
        "load_type": "FULL",
        "started_at": started_at.isoformat(),
        "status": "RUNNING",
        "tables": [],
    }

    try:

        with get_connection() as conn:

            conn.execute(
                "SET TRANSACTION ISOLATION LEVEL "
                "REPEATABLE READ READ ONLY"
            )

            for table_config in CONFIG["tables"]:

                result = extract_table(
                    conn,
                    table_config,
                    batch_dir,
                )

                manifest["tables"].append(result)

        manifest["status"] = "SUCCESS"

    except Exception:

        manifest["status"] = "FAILED"
        logger.exception("Full extraction failed")
        raise

    finally:

        manifest["completed_at"] = (
            datetime.now(timezone.utc).isoformat()
        )

        manifest["total_source_rows"] = sum(
            t["source_count"]
            for t in manifest["tables"]
        )

        manifest["total_parquet_rows"] = sum(
            t["parquet_count"]
            for t in manifest["tables"]
        )

        with open(
            batch_dir / "manifest.json", "w"
        ) as file:
            json.dump(manifest, file, indent=2)

    print("\n" + "=" * 55)
    print("FULL EXTRACTION COMPLETE")
    print("=" * 55)

    print(f"Batch ID:      {batch_id}")
    print(f"Tables:        {len(manifest['tables'])}")
    print(f"Source rows:   {manifest['total_source_rows']:,}")
    print(f"Parquet rows:  {manifest['total_parquet_rows']:,}")
    print(f"Output:        {batch_dir}")
    print(f"Status:        {manifest['status']}")


if __name__ == "__main__":
    main()
