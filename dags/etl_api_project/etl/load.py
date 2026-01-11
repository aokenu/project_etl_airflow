from airflow.providers.snowflake.hooks.snowflake import SnowflakeHook
from snowflake.connector.pandas_tools import write_pandas


def load_to_snowflake(df, table_name: str):
    hook = SnowflakeHook(
        snowflake_conn_id="snowflake_default"
    )

    conn = hook.get_conn()

    success, nchunks, nrows, _ = write_pandas(
        conn,
        df,
        table_name,
        auto_create_table=True
    )

    conn.close()