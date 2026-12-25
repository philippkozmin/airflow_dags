"""Run on incoming Asset events and publish orders/items Asset events."""
from datetime import datetime, timedelta, timezone

from airflow.sdk import Asset, DAG, task

incoming = Asset(
    name="logos_test.input",
    uri="x-logos-cloud://assets-test/20261217/input",
    extra={"description": "Incoming events that trigger logos_assets_test_20261217."},
)

orders = Asset(
    name="logos_test.orders",
    uri="x-logos-cloud://assets-test/20261217/orders",
    extra={"description": "Test orders Asset; no external table or file is created."},
)
items = Asset(
    name="logos_test.items",
    uri="x-logos-cloud://assets-test/20261217/items",
    extra={"description": "Test items Asset; no external table or file is created."},
)

with DAG(
    dag_id="logos_assets_test_20261217",
    description="Input: logos_test.input; outputs: logos_test.orders and logos_test.items",
    start_date=datetime(2026, 12, 16, tzinfo=timezone.utc),
    schedule=[incoming],
    catchup=False,
    is_paused_upon_creation=False,
    max_active_runs=1,
    dagrun_timeout=timedelta(minutes=5),
    default_args={"retries": 0, "execution_timeout": timedelta(seconds=30)},
    tags=["logos-cloud", "assets", "test"],
) as dag:
    @task(task_id="publish_orders", inlets=[incoming], outlets=[orders], do_xcom_push=False)
    def publish_orders():
        print("Hello world: logos_test.orders")

    @task(task_id="publish_items", inlets=[incoming], outlets=[items], do_xcom_push=False)
    def publish_items():
        print("Hello world: logos_test.items")

    publish_orders()
    publish_items()
