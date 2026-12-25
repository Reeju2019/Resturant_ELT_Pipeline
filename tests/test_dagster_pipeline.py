"""Runs the whole Dagster job on the real CSV files and made-up support tickets."""

import json

import duckdb
import pytest

from src.repository import defs
from src.resources.azure import AzureBlobResource
from src.resources.warehouse import DuckDBResource


def made_up_tickets(order_ids: list[str]) -> str:
    """Two tickets for the first order, one for the second and one without an order."""
    orders = [order_ids[0], order_ids[0], order_ids[1], None]
    return "\n".join(
        json.dumps(
            {
                "ticket_id": f"ticket-{number}",
                "customer_external_id": "customer",
                "order_id": order_id,
                "channel": "email",
                "priority": "low",
                "status": "closed",
                "category": "test",
                "subject": "Made up",
                "body": "Made up",
                "sentiment": "neutral",
                "sla_due_at": "2017-01-02T00:00:00",
                "first_response_at": "2017-01-01T01:00:00",
                "resolved_at": "2017-01-01T02:00:00",
                "updated_at": "2017-01-01T02:00:00",
                "tags": ["test"],
                "agent_id": "agent",
            }
        )
        for number, order_id in enumerate(orders)
    )


class Blob:
    """Stands in for one file in Azure."""

    name = "tickets.jsonl"

    def __init__(self, text: str):
        self.text = text

    def readall(self) -> bytes:
        return self.text.encode()


class Container:
    """Stands in for the Azure container, which needs a private link."""

    def __init__(self, text: str):
        self.blob = Blob(text)

    def list_blobs(self):
        return [self.blob]

    def get_blob_client(self, _name):
        return self

    def download_blob(self):
        return self.blob


@pytest.fixture(name="warehouse")
def fixture_warehouse(tmp_path, monkeypatch):
    """A new warehouse file for each test."""
    path = tmp_path / "warehouse.duckdb"
    order_ids = [
        row[0]
        for row in duckdb.sql(
            "SELECT id FROM 'data/csv/raw_orders.csv' ORDER BY id LIMIT 2"
        ).fetchall()
    ]
    monkeypatch.setattr(
        "src.resources.azure.ContainerClient.from_container_url",
        lambda _url: Container(made_up_tickets(order_ids)),
    )
    return path


def test_full_job_fills_every_layer(warehouse):
    """Bronze, silver and gold all run, in this order."""
    result = defs.get_job_def("full_elt_pipeline").execute_in_process(
        resources={
            "duckdb": DuckDBResource(database_path=str(warehouse)),
            "azure_blob": AzureBlobResource(container_sas_url="made-up"),
        }
    )
    assert result.success

    with duckdb.connect(str(warehouse)) as conn:

        def count(table):
            return conn.execute(f"SELECT COUNT(*) FROM {table}").fetchone()[0]

        assert count("bronze.raw_orders") == count("silver.orders") == 63148
        assert count("gold.fact_orders") == 63148
        assert count("silver.tickets") == 4
        assert conn.execute(
            "SELECT ticket_count FROM gold.tickets_per_order ORDER BY ticket_count DESC"
        ).fetchall() == [(2,), (1,)]
        value, tickets = conn.execute("SELECT * FROM gold.metrics").fetchone()

    assert float(value) == 1054.22
    assert tickets == 1.5


def test_jobs_run_one_step_at_a_time():
    """DuckDB allows one writing process, so parallel steps would lock each other out."""
    job = defs.get_job_def("full_elt_pipeline")
    assert job.executor_def.name == "in_process"
