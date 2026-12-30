"""NYC Yellow Taxi batch ETL.

Orchestrator-agnostic building blocks (extract -> transform -> load -> checks).
The Airflow DAG in ``dags/`` wires them together; ``python -m taxi_etl.cli``
runs the same steps without Airflow for local debugging.
"""
