# dags

Airflow DAGs: `shiptrack_daily` and `shiptrack_maintenance`. Arrive in PR 8.

DAGs only order and retry steps. They use the scheduled date, never "today", and hold no business logic.
