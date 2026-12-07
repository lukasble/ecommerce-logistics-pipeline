import os
import re
from pathlib import Path
import pandas as pd
import snowflake.connector
from snowflake.connector.pandas_tools import write_pandas
from kaggle.api.kaggle_api_extended import KaggleApi


DATASET_SLUG = "olistbr/brazilian-ecommerce"
RAW_DATA_DIR = Path("/opt/airflow/include/data/olist")
TARGET_SCHEMA = "BRONZE"


def sanitize_table_name(filename: str) -> str:
    name = Path(filename).stem.lower()
    name = re.sub(r"^olist_", "", name)
    name = re.sub(r"_dataset$", "", name)
    name = re.sub(r"[^a-z0-9_]+", "_", name).strip("_")
    return name.upper()


def download_olist_dataset(output_dir: Path) -> list[Path]:
    output_dir.mkdir(parents=True, exist_ok=True)
    api = KaggleApi()
    api.authenticate()
    api.dataset_download_files(DATASET_SLUG, path=str(output_dir), unzip=True, quiet=False)

    csv_files = sorted(output_dir.rglob("*.csv"))
    if not csv_files:
        raise FileNotFoundError(f"No CSV files found in {output_dir} after downloading {DATASET_SLUG}.")
    return csv_files


def get_snowflake_connection():
    required_vars = [
        "SNOWFLAKE_ACCOUNT",
        "SNOWFLAKE_USER",
        "SNOWFLAKE_PASSWORD",
        "SNOWFLAKE_ROLE",
        "SNOWFLAKE_WAREHOUSE",
        "SNOWFLAKE_DATABASE",
    ]
    missing = [var for var in required_vars if not os.environ.get(var)]
    if missing:
        raise EnvironmentError(f"Missing required Snowflake environment variables: {', '.join(missing)}")

    return snowflake.connector.connect(
        account=os.environ["SNOWFLAKE_ACCOUNT"],
        user=os.environ["SNOWFLAKE_USER"],
        password=os.environ["SNOWFLAKE_PASSWORD"],
        role=os.environ["SNOWFLAKE_ROLE"],
        warehouse=os.environ["SNOWFLAKE_WAREHOUSE"],
        database=os.environ["SNOWFLAKE_DATABASE"],
        schema=TARGET_SCHEMA,
    )


def load_bronze_tables(csv_files: list[Path]) -> dict[str, int]:
    row_counts: dict[str, int] = {}
    conn = get_snowflake_connection()
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {TARGET_SCHEMA}")
            cur.execute(f"USE SCHEMA {TARGET_SCHEMA}")

        for csv_path in csv_files:
            table_name = sanitize_table_name(csv_path.name)
            df = pd.read_csv(csv_path, low_memory=False)
            df.columns = [re.sub(r"[^A-Z0-9_]+", "_", col.strip().upper()) for col in df.columns]

            success, _, num_rows, _ = write_pandas(
                conn=conn,
                df=df,
                table_name=table_name,
                schema=TARGET_SCHEMA,
                database=os.environ["SNOWFLAKE_DATABASE"],
                auto_create_table=True,
                overwrite=True,
                quote_identifiers=False,
            )
            if not success:
                raise RuntimeError(f"Failed to write {csv_path.name} into {TARGET_SCHEMA}.{table_name}")

            row_counts[table_name] = num_rows
            print(f"Loaded {TARGET_SCHEMA}.{table_name} ({num_rows} rows) from {csv_path.name}")
    finally:
        conn.close()

    return row_counts


def main() -> None:
    csv_files = download_olist_dataset(RAW_DATA_DIR)
    counts = load_bronze_tables(csv_files)
    print(f"Bronze load complete. Loaded {len(counts)} tables.")


if __name__ == "__main__":
    main()