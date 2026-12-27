"""Loads one batch of data/ into the raw dataset, as the pipeline would land it.

    cdc_orders, cdc_payments   appended (batch 2 also adds the payments.gateway column)
    customers                  replaced by the batch's export
    finance_daily_revenue      created empty with batch 1 and filled with batch 2: it covers orders to 16 Apr

Each batch is loaded once: batch 2 adds a column, which cannot be added again.
"""

from pathlib import Path

from google.cloud import bigquery

DATA = Path(__file__).resolve().parent.parent / "data"
EVENT = "event_id:STRING kafka_offset:INT64 op:STRING lsn:INT64 source_ts:TIMESTAMP ingested_at:TIMESTAMP id:INT64"
TIMES = "created_at:TIMESTAMP updated_at:TIMESTAMP"
COLUMNS = {
    "cdc_orders": f"{EVENT} user_id:INT64 status:STRING {TIMES}",
    "cdc_payments": f"{EVENT} order_id:INT64 payment_method:STRING amount:INT64 status:STRING {TIMES}",
    "customers": f"id:INT64 first_name:STRING last_name:STRING email:STRING phone:STRING {TIMES} is_test:BOOL",
    "finance_daily_revenue": "order_date:DATE payment_method:STRING order_count:INT64 amount:NUMERIC",
}


def schema(columns: str) -> list[bigquery.SchemaField]:
    return [bigquery.SchemaField(*column.split(":")) for column in columns.split()]


def load(client: bigquery.Client, batch: int) -> None:
    if "raw" not in {d.dataset_id for d in client.list_datasets()}:
        client.create_dataset("raw")
        client.create_table(
            bigquery.Table(f"{client.project}.raw.finance_daily_revenue", schema(COLUMNS["finance_daily_revenue"]))
        )
    folder = DATA / f"batch_{batch}"
    files = [("cdc_orders", folder, "WRITE_APPEND"), ("cdc_payments", folder, "WRITE_APPEND")]
    files.append(("customers", folder, "WRITE_TRUNCATE"))
    if batch == 2:
        client.query("alter table raw.cdc_payments add column gateway string").result(timeout=30)
        files.append(("finance_daily_revenue", DATA, "WRITE_TRUNCATE"))
    for table, source, mode in files:
        columns = COLUMNS[table]
        if table == "cdc_payments" and batch == 2:
            columns += " gateway:STRING"
        config = bigquery.LoadJobConfig(
            schema=schema(columns), source_format="CSV", skip_leading_rows=1, write_disposition=mode
        )
        with open(source / f"{table}.csv", "rb") as f:
            client.load_table_from_file(f, f"{client.project}.raw.{table}", job_config=config).result(timeout=60)
        rows = next(iter(client.query(f"select count(*) as n from raw.{table}").result(timeout=30))).n
        print(f"  raw.{table}: {rows} rows")
