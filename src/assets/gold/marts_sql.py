"""Gold layer SQL mart assets.

The SQL reads its tables from DuckDB. `deps` only sets the order: these assets return
nothing, so there is no value that Dagster could load as an input.
"""

from dagster import asset, AssetExecutionContext
from src.resources.warehouse import DuckDBResource


def read_sql_file(filename: str) -> str:
    """Read SQL file from sql/gold directory."""
    with open(f"sql/gold/{filename}", "r", encoding="utf-8") as f:
        return f.read()


@asset(
    group_name="gold",
    deps=["orders", "items"],
    metadata={"schema": "gold"},
)
def fact_orders(
    context: AssetExecutionContext,
    duckdb: DuckDBResource,
) -> None:
    """Create fact_orders mart with order totals."""
    sql = read_sql_file("fact_orders.sql")
    conn = duckdb.get_connection()
    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS gold")
        conn.execute(sql)
        count = conn.execute("SELECT COUNT(*) FROM gold.fact_orders").fetchone()[0]
        context.log.info(f"Created gold.fact_orders with {count} rows")
    finally:
        conn.close()


@asset(
    group_name="gold",
    deps=["tickets"],
    metadata={"schema": "gold"},
)
def tickets_per_order(
    context: AssetExecutionContext,
    duckdb: DuckDBResource,
) -> None:
    """Create tickets_per_order mart."""
    sql = read_sql_file("tickets_per_order.sql")
    conn = duckdb.get_connection()
    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS gold")
        conn.execute(sql)
        count = conn.execute("SELECT COUNT(*) FROM gold.tickets_per_order").fetchone()[
            0
        ]
        context.log.info(f"Created gold.tickets_per_order with {count} rows")
    finally:
        conn.close()


@asset(
    group_name="gold",
    deps=["fact_orders", "tickets_per_order"],
    metadata={"schema": "gold"},
)
def metrics(
    context: AssetExecutionContext,
    duckdb: DuckDBResource,
) -> None:
    """Create metrics mart with AOV and ticket metrics."""
    sql = read_sql_file("metrics.sql")
    conn = duckdb.get_connection()
    try:
        conn.execute("CREATE SCHEMA IF NOT EXISTS gold")
        conn.execute(sql)

        # Fetch and log the metrics
        result = conn.execute("SELECT * FROM gold.metrics").fetchone()
        if result:
            aov, avg_tickets = result
            context.log.info("📊 KPIs:")
            context.log.info(f"   Average Order Value (AOV): ${aov:.2f}")
            context.log.info(f"   Avg Tickets per Order: {avg_tickets:.2f}")
    finally:
        conn.close()
