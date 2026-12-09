"""InsureCraft ELT: Airflow extracts and loads raw data, dbt transforms it, then we reconcile with week 3.

The task code is already written in insurecraft_etl/elt_tasks.py (your week 3 extractors, reused).
Your job: wire it into a DAG. One task is done for you as a pattern.
Works with Airflow 3 (airflow.sdk) and Airflow 2.x.

In the shared sandbox this file lives at /dags/<your username>/<repo>/dags/insurecraft_elt.py, so the DAG ID
carries your username: everybody's DAGs appear in one Airflow and must not clash.
"""
from __future__ import annotations

import os
import sys
from pathlib import Path

import pendulum
from dotenv import load_dotenv

try:
    from airflow.sdk import dag, task                                  # Airflow 3
except ImportError:  # pragma: no cover
    from airflow.decorators import dag, task                           # Airflow 2
try:
    from airflow.providers.standard.operators.bash import BashOperator  # Airflow 3
except ImportError:  # pragma: no cover
    from airflow.operators.bash import BashOperator                    # Airflow 2

HERE = Path(__file__).resolve()
sys.path.insert(0, str(HERE.parent))   # Airflow only adds /dags to the path: this lets the tasks import insurecraft_etl
REPO_ROOT = HERE.parents[1]            # the folder that holds .env, dags/ and dbt/
load_dotenv(REPO_ROOT / ".env")        # the sandbox does not set the database variables for you

try:   # in the sandbox your folder name is your username: /dags/<username>/...
    USERNAME = HERE.relative_to("/dags").parts[0]
    OUTPUT_DIR = Path("/dags") / USERNAME / "output"    # the one place the Airflow worker can write
except ValueError:  # running somewhere else, for example a local test
    USERNAME = os.environ.get("USER", "local")
    OUTPUT_DIR = REPO_ROOT / "output"

_dbt_dir = Path(os.environ.get("INSURECRAFT_DBT_DIR", "dbt/insurecraft"))
DBT_DIR = _dbt_dir if _dbt_dir.is_absolute() else REPO_ROOT / _dbt_dir
DBT_BIN = os.environ.get("INSURECRAFT_DBT_BIN", "dbt")   # in the sandbox: the full path to the shared dbt
# dbt writes target/ and logs/ while it runs. The worker cannot write in your repo folder, so send them to output/.
DBT_ENV = {
    "DBT_TARGET_PATH": str(OUTPUT_DIR / "dbt" / "target"),
    "DBT_LOG_PATH": str(OUTPUT_DIR / "dbt" / "logs"),
    "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
}


@dag(
    dag_id=f"{USERNAME}_insurecraft_elt",
    schedule=None,  # you trigger it by hand: a schedule would run it every night against the shared database
    start_date=pendulum.datetime(2026, 11, 1, tz="Europe/London"),
    catchup=False,  # set explicitly: the default differs between Airflow 2 and 3
    default_args={"owner": USERNAME, "retries": 0},
    tags=["insurecraft", "through-line"],
)
def insurecraft_elt():

    @task
    def extract_load_claims() -> int:
        # Import inside the task so the scheduler can parse this file quickly.
        from insurecraft_etl import elt_tasks
        return elt_tasks.extract_load_claims()

    # TODO 1: tasks for extract_load_payments, extract_load_policyholders and lookup_load_postcodes,
    #         following the pattern above.
    @task
    def extract_load_payments() -> int:
        from insurecraft_etl import elt_tasks
        return elt_tasks.extract_load_payments()

    @task
    def extract_load_policyholders() -> int:
        from insurecraft_etl import elt_tasks
        return elt_tasks.extract_load_policyholders()

    @task
    def extract_load_postcodes() -> int:
        from insurecraft_etl import elt_tasks
        return elt_tasks.lookup_load_postcodes()

    # TODO 2 (Wednesday afternoon onwards): a BashOperator called dbt_build with
    #         bash_command=f"cd {DBT_DIR} && {DBT_BIN} build --profiles-dir ."
    #         env=DBT_ENV, append_env=True   (keeps the passwords from .env and adds the dbt output folders)
    dbt_build = BashOperator(
    task_id="dbt_build",
    bash_command=f"cd {DBT_DIR} && {DBT_BIN} build --profiles-dir .",
    env=DBT_ENV, append_env=True
    )
    @task
    def reconcile() -> None:
        from insurecraft_etl import elt_tasks
        elt_tasks.reconcile()

    claims = extract_load_claims()
    # TODO 4: dependencies. Postcodes can only be looked up after policyholders are loaded.
    #         dbt_build waits for every load; reconcile runs after dbt_build.
    
    extractPay = extract_load_payments()
    extractPost = extract_load_postcodes()
    extractPol = extract_load_policyholders()
    extractPay >> extractPost
    extractPol >> extractPost
    extractPost >> dbt_build
    dbt_build >> reconcile()  # wait for dbt to finish before reconciling
insurecraft_elt()