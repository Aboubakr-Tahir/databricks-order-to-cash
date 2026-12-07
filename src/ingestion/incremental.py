
import json
from datetime import datetime, timezone
from uuid import uuid4

import pyarrow as pa
import pyarrow.parquet as pq

from psycopg import sql
from psycopg.rows import dict_row

from src.data_generator.database import get_connection
from src.ingestion.extract import (
    CONFIG,
    LANDING_DIR,
    get_arrow_schema,
)
from src.ingestion.checkpoint import load_checkpoint


def extract_incremental(
    conn, table_config, checkpoint, batch_dir
):

    schema = table_config["schema"]
    table = table_config["table"]
    pk = table_config["primary_key"]
    watermark = table_config["watermark"]

    source = f"{schema}.{table}"
    target = f"{schema}_{table}"

    previous_watermark = checkpoint["watermarks"][source]

    arrow_schema = get_arrow_schema(
        conn, schema, table
    )

    with conn.cursor(row_factory=dict_row) as cur:

        if previous_watermark is None:

            query = sql.SQL("""
                SELECT *
                FROM {}
                ORDER BY {}, {}
            """).format(
                sql.Identifier(schema, table),
                sql.Identifier(watermark),
                sql.Identifier(pk),
            )

            cur.execute(query)

        else:

            query = sql.SQL("""
                SELECT *
                FROM {}
                WHERE {} > %s
                ORDER BY {}, {}
            """).format(
                sql.Identifier(schema, table),
                sql.Identifier(watermark),
                sql.Identifier(watermark),
                sql.Identifier(pk),
            )

            cur.execute(
                query,
                (datetime.fromisoformat(previous_watermark),)
            )

        records = cur.fetchall()

    if not records:
        print(f"SKIPPED | {source} | No changes")
        return None

    arrow_table = pa.Table.from_pylist(
        records,
        schema=arrow_schema
    )

    file_path = batch_dir / f"{target}.parquet"

    pq.write_table(
        arrow_table,
        file_path,
        compression="snappy"
    )

    parquet_count = pq.ParquetFile(
        file_path
    ).metadata.num_rows

    assert parquet_count == len(records)

    max_watermark = max(
        record[watermark] for record in records
    )

    print(
        f"EXTRACTED | {source} | "
        f"{len(records)} changed rows"
    )

    return {
        "source_table": source,
        "target_table": target,
        "primary_key": pk,
        "watermark_column": watermark,
        "previous_watermark": previous_watermark,
        "max_watermark": max_watermark.isoformat(),
        "file_name": file_path.name,
        "source_count": len(records),
        "parquet_count": parquet_count,
        "file_size_bytes": file_path.stat().st_size,
        "status": "SUCCESS"
    }


def main():

    checkpoint = load_checkpoint()

    started_at = datetime.now(timezone.utc)

    batch_id = (
        started_at.strftime("%Y%m%dT%H%M%SZ")
        + "_"
        + uuid4().hex[:8]
    )

    batch_dir = (
        LANDING_DIR / "incremental" / batch_id
    )

    batch_dir.mkdir(parents=True, exist_ok=False)

    manifest = {
        "batch_id": batch_id,
        "load_type": "INCREMENTAL",
        "previous_batch_id": checkpoint["last_batch_id"],
        "started_at": started_at.isoformat(),
        "status": "RUNNING",
        "tables": []
    }

    try:

        with get_connection() as conn:

            conn.execute(
                "SET TRANSACTION ISOLATION LEVEL "
                "REPEATABLE READ READ ONLY"
            )

            for table_config in CONFIG["tables"]:

                result = extract_incremental(
                    conn,
                    table_config,
                    checkpoint,
                    batch_dir
                )

                if result is not None:
                    manifest["tables"].append(result)

        manifest["status"] = "SUCCESS"

    except Exception:

        manifest["status"] = "FAILED"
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

    print("\nINCREMENTAL EXTRACTION COMPLETE")
    print(f"Batch ID: {batch_id}")
    print(f"Changed tables: {len(manifest['tables'])}")
    print(f"Changed rows: {manifest['total_source_rows']}")
    print(f"Status: {manifest['status']}")

    return manifest


if __name__ == "__main__":
    main()
