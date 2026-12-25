# airflow_dags

## dlp_dag_example

Hourly demo refresh in preprod, at minute 0 (`0 * * * *`, Europe/Moscow).
Three sequential tasks: `source_to_ods` -> `ods_to_dds` -> `dds_to_marts`.
Catchup is disabled, runs cannot overlap, and the DAG is initially unpaused.

DAG: `dags/dlp_dag_example.py`. Versioned SQL: `scripts/dlp_dag_example/`.
Each script replaces its target demo table from the preceding layer, preserving
existing cleaning/calculation/aggregation logic without appending duplicate rows.
Catalog: `scale2026-restcatalog`; table in each layer: `dlp_demo_orders`.
Connection: `oqw0dl2e6wpe7`; workbook: `139mu7je0460k`.

| SQL script/task | Saved DLP SQL query |
| --- | --- |
| source_to_ods | 24b8g34xz81il |
| ods_to_dds | 46dai9usofw2n |
| dds_to_marts | uw3082o0uhbqd |

Airflow runs these saved queries; changes to SQL files must also be applied to the
corresponding saved DLP query before deployment. Worker authentication uses the
attached service account via `yandexcloud.SDK()` inside each task; the account
must have access to the workbook/connection in organization
`aatjshkh6qiphjpq10tv`. No desktop credentials are used. The shared `dlp_sdk_preprod.py`
uses the existing worker-network endpoint `https://api.preprod.datalens.tech:20197`.
A non-success SQL response fails the task and prevents downstream execution.

Local validation used Airflow/SDK stubs (Airflow is not installed locally),
plus a real sequential SQL run through DLP MCP with the desktop preprod profile.
Publishing to Git does not by itself verify scheduler import or worker access.

## Production SQL SDK

`dags_prod/dlp_sdk.py` uses `https://api.datalens.tech/rpc/runSqlQuery`
(without an explicit port); `environment="prod"` is the default and only supported
environment. Pass `org_id` explicitly for the target production organization.
The existing preprod DAG imports `dags/dlp_sdk_preprod.py`.

## Asset registration test

`dags/logos_assets_test.py` defines `logos_assets_test_20261217` for Airflow 3.x.
The DAG runs when an event arrives for its incoming Asset. Airflow registers the
Assets while parsing the DAG:

| Role | Asset name | URI |
| --- | --- | --- |
| Input | `logos_test.input` | `x-logos-cloud://assets-test/20261217/input` |
| Output | `logos_test.orders` | `x-logos-cloud://assets-test/20261217/orders` |
| Output | `logos_test.items` | `x-logos-cloud://assets-test/20261217/items` |

Each run executes two independent print tasks and publishes one event for each
output Asset. No external tables or files are created. Events added directly to
`logos_test.orders` do not trigger this DAG, because it subscribes only to
`logos_test.input`.

Both tasks read these Airflow Variables during execution:

| Variable | Example value | Purpose |
| --- | --- | --- |
| `logos_test_greeting` | `Hello world` | Greeting printed alongside the output Asset name |
| `logos_test_repeat_count` | `2` | Positive integer: how many times each task prints the greeting |

Create both Variables before running this DAG. Editing their values in Airflow
changes subsequent task executions without modifying or redeploying the DAG.
Missing Variables or an invalid repeat count fail the task; no default values
hide a configuration error. Each successful task still publishes exactly one
output Asset event, regardless of the number of printed greetings.

New DAG registrations start unpaused. An existing paused DAG must be unpaused
before publishing input events; `is_paused_upon_creation` does not change its
current pause state. Closely spaced input events may be combined into one run.
To demonstrate two separate event-triggered runs, publish the second input event
after Airflow has consumed the first one.

## Small e-com PostgreSQL connection

Airflow Connection `small_ecom_postgres` uses PostgreSQL database `dl_oms`
(the small e-com orders database). Credentials are stored in Airflow Connections,
not in this repository. The connection keeps both configured PostgreSQL hosts and
uses `target_session_attrs=read-write` to select the writable host.

TLS uses `sslmode=verify-full` and the public Yandex Cloud CA certificate in
`dags/certs/yandex-cloud-root.crt`, originally obtained from
https://storage.yandexcloud.net/cloud-certs/RootCA.pem. On this Managed Airflow
cluster the configured certificate path is
`/opt/airflow/dags/repo/dags/certs/yandex-cloud-root.crt`.

Using the connection with `PostgresHook` or PostgreSQL SQL operators requires
`apache-airflow-providers-postgres` in the Airflow cluster's Python dependencies.
