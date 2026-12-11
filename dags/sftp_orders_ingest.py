"""sftp_orders_ingest - pick up Acme's daily orders files from SFTP, safely.

Flow:  wait for files -> list them -> for each file: download, verify, validate,
       save locally (atomic), then move the remote file to archive/ (or error/).
"""
from __future__ import annotations

import os
import shutil
import tempfile
from datetime import timedelta
from pathlib import Path

import pendulum
from airflow.providers.sftp.hooks.sftp import SFTPHook
from airflow.providers.sftp.sensors.sftp import SFTPSensor
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

from orders_checks import BadFileError, read_expected_sha, sha256_of, validate_orders_csv

CONN_ID = "acme_sftp"
INBOUND = "/upload/inbound"
ARCHIVE = "/upload/archive"
ERROR = "/upload/error"
PATTERN = "orders_*.csv"          # does NOT match "orders_x.csv.part" -> half-uploads are ignored
LOCAL_DIR = Path(os.environ.get("ORDERS_LOCAL_DIR", "/opt/airflow/data/orders"))

default_args = {
    "retries": 3,                               # transient errors: try again...
    "retry_delay": timedelta(seconds=30),
    "retry_exponential_backoff": True,          # ...waiting longer each time
    "max_retry_delay": timedelta(minutes=10),
}


def move_remote(sftp, src: str, dst_dir: str) -> None:
    """Move a remote file into another folder; skip quietly if it is already gone."""
    try:
        sftp.posix_rename(src, f"{dst_dir}/{src.rsplit('/', 1)[-1]}")
    except FileNotFoundError:
        pass


@dag(
    schedule="@daily",
    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),
    catchup=False,
    max_active_runs=1,
    default_args=default_args,
    tags=["sftp", "learning"],
)
def sftp_orders_ingest():
    wait_for_orders = SFTPSensor(
        task_id="wait_for_orders",
        sftp_conn_id=CONN_ID,
        path=INBOUND,
        file_pattern=PATTERN,
        poke_interval=60,
        timeout=6 * 60 * 60,
        mode="reschedule",
    )

    @task
    def list_ready_files() -> list[str]:
        hook = SFTPHook(ssh_conn_id=CONN_ID)
        hook.create_directory(ARCHIVE)
        hook.create_directory(ERROR)
        names = sorted(hook.get_files_by_pattern(INBOUND, PATTERN))
        print(f"ready: {names}")
        return names

    @task
    def ingest_file(name: str) -> dict:
        remote_csv = f"{INBOUND}/{name}"
        remote_sha = f"{remote_csv}.sha256"
        hook = SFTPHook(ssh_conn_id=CONN_ID)

        with hook.get_managed_conn() as sftp, tempfile.TemporaryDirectory() as tmp:
            local_tmp = Path(tmp) / name
            try:
                try:
                    with sftp.open(remote_sha) as f:
                        expected = read_expected_sha(f.read().decode())
                except FileNotFoundError:
                    raise BadFileError(f"missing checksum file {remote_sha}") from None

                for attempt in (1, 2):
                    sftp.get(remote_csv, str(local_tmp))
                    if sha256_of(local_tmp) == expected:
                        break
                    print(f"checksum mismatch on attempt {attempt}")
                else:
                    raise BadFileError("checksum still wrong after 2 downloads")

                rows = validate_orders_csv(local_tmp)

            except BadFileError as exc:
                move_remote(sftp, remote_csv, ERROR)
                move_remote(sftp, remote_sha, ERROR)
                raise AirflowFailException(f"{name} moved to {ERROR}: {exc}") from exc

            LOCAL_DIR.mkdir(parents=True, exist_ok=True)
            final = LOCAL_DIR / name
            part = LOCAL_DIR / f"{name}.part"
            shutil.copyfile(local_tmp, part)
            os.replace(part, final)

            move_remote(sftp, remote_csv, ARCHIVE)
            move_remote(sftp, remote_sha, ARCHIVE)

        print(f"{name}: {rows} rows -> {final}")
        return {"file": name, "rows": rows}

    files = list_ready_files()
    wait_for_orders >> files
    ingest_file.expand(name=files)


sftp_orders_ingest()