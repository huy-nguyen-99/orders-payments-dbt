"""A throwaway local BigQuery to run the project on. No Google account, no network, no cost.

    python sandbox/sandbox.py install   download the emulator into .sandbox/ (checksum verified)
    python sandbox/sandbox.py verify    the take-home's steps end to end; output saved in build_output/
    python sandbox/sandbox.py up        both batches built, kept running until Ctrl+C

Each run starts from an empty warehouse, on free ports, and stops the emulator at the end. The emulator is restarted
between stages, with its data kept in .sandbox/: every DROP reloads all its tables without freeing memory, and it
crashes at 2 GB (see forget_query_results).
"""

import contextlib
import hashlib
import io
import os
import platform
import re
import socket
import sqlite3
import subprocess
import sys
import tarfile
import time
import urllib.request
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from google.auth.credentials import AnonymousCredentials
from google.cloud import bigquery
from load_raw import load

ROOT = Path(__file__).resolve().parent.parent
EMULATOR = ROOT / ".sandbox" / "bigquery-emulator"
OUTPUT = ROOT / "build_output"
PROJECT = "local-sandbox"
RELEASE = "https://github.com/goccy/bigquery-emulator/releases/download/v0.8.1"
COMPARED = ("dw_core.orders_current", "dw_core.payments_current", "dw_marts.daily_revenue")
BUILD = ("build", "--exclude-resource-type", "unit_test")


def install() -> None:
    machine = "arm64" if platform.machine() in ("arm64", "aarch64") else "amd64"
    name = f"bigquery-emulator_v0.8.1_{platform.system().lower()}_{machine}.tar.gz"
    checksums = urllib.request.urlopen(f"{RELEASE}/checksums.txt", timeout=60).read().decode()
    expected = next(line.split()[0] for line in checksums.splitlines() if line.endswith(name))
    archive = urllib.request.urlopen(f"{RELEASE}/{name}", timeout=300).read()
    if hashlib.sha256(archive).hexdigest() != expected:
        raise SystemExit("emulator checksum does not match: not installed")
    EMULATOR.parent.mkdir(exist_ok=True)
    with tarfile.open(fileobj=io.BytesIO(archive)) as tar:
        EMULATOR.write_bytes(tar.extractfile("bigquery-emulator").read())
    EMULATOR.chmod(0o755)
    print(f"installed {EMULATOR.relative_to(ROOT)}")


def free_port() -> int:
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


def wait_for(port: int) -> None:
    for _ in range(100):
        with contextlib.suppress(OSError), socket.create_connection(("127.0.0.1", port), timeout=1):
            return
        time.sleep(0.1)
    raise SystemExit("the sandbox did not start")


def forget_query_results(database: Path) -> None:
    """The emulator keeps each query's result as a table named by a random id. Dropping them between stages keeps its
    catalog small, or the third build runs out of memory. Tables that dbt or the loader made are not touched."""
    uuid = "[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}"
    with contextlib.closing(sqlite3.connect(database)) as connection, connection:
        names = [name for (name,) in connection.execute("select name from googlesqlite_catalog")]
        for name in names:
            if re.fullmatch(f"{PROJECT}_{uuid}_{uuid}", name):
                connection.execute(f'drop table if exists "{name}"')
                connection.execute("delete from googlesqlite_catalog where name = ?", (name,))


@contextlib.contextmanager
def running(name: str, fresh: bool = False):
    """Starts the named warehouse (emptied when fresh) and the proxy; yields the port dbt uses."""
    if not EMULATOR.exists():
        raise SystemExit("run `make setup` first")
    database = EMULATOR.parent / f"{name}.db"
    if fresh:
        for file in EMULATOR.parent.glob(f"{name}.db*"):
            file.unlink()
    elif database.exists():
        forget_query_results(database)
    emulator, grpc, port = free_port(), free_port(), free_port()
    commands = (
        [
            str(EMULATOR),
            "--host=127.0.0.1",
            f"--port={emulator}",
            f"--grpc-port={grpc}",
            f"--project={PROJECT}",
            f"--database={database}",
        ],
        [sys.executable, str(ROOT / "sandbox" / "bigquery_proxy.py"), str(port), str(emulator)],
    )
    with open(EMULATOR.parent / f"{name}.log", "w" if fresh else "a") as log:
        # BigQuery works in UTC; the emulator would use this machine's time zone
        utc = os.environ | {"TZ": "UTC"}
        processes = [subprocess.Popen(c, stdout=log, stderr=log, env=utc) for c in commands]
        try:
            wait_for(emulator)
            wait_for(port)
            yield port
        finally:
            for p in processes:
                p.terminate()
            for p in processes:
                p.wait(timeout=10)


def connect(port: int) -> bigquery.Client:
    return bigquery.Client(PROJECT, AnonymousCredentials(), client_options={"api_endpoint": f"http://127.0.0.1:{port}"})


def dbt(name: str, port: int, *args: str, save_as: str | None = None) -> None:
    """Runs dbt against the sandbox only: Google and dbt settings of the caller's shell are left out."""
    env = {k: v for k, v in os.environ.items() if not k.startswith(("GOOGLE_", "DBT_"))}
    work = EMULATOR.parent / name  # each sandbox its own artifacts: two dbt runs must not share target/
    env |= {"SANDBOX_PORT": str(port), "DBT_PROFILES_DIR": str(ROOT)}
    env |= {"DBT_TARGET_PATH": str(work / "target"), "DBT_LOG_PATH": str(work / "logs")}
    command = [str(Path(sys.executable).parent / "dbt"), "--no-use-colors", *args, "--target", "sandbox"]
    result = subprocess.run(command, cwd=ROOT, env=env, capture_output=True, text=True, timeout=900)
    print(f"[{name}] $ dbt {' '.join(args)}\n{result.stdout}", flush=True)
    if save_as:
        (OUTPUT / save_as).write_text(f"$ dbt {' '.join(args)}\n{result.stdout.replace(str(ROOT), '.')}")
    if result.returncode:
        raise SystemExit(f"[{name}] dbt {args[0]} failed\n{result.stderr}")


def contents(client) -> dict[str, list[tuple]]:
    """Every row and column of the compared tables, sorted."""
    return {
        table: sorted((r.values() for r in client.query(f"select * from {table}").result(timeout=60)), key=repr)
        for table in COMPARED
    }


def compare(before: dict, after: dict) -> list[str]:
    return [
        f"{'EQUAL' if before[t] == after[t] and after[t] else 'DIFFERENT'}  {t}: "
        f"{len(before[t])} and {len(after[t])} rows"
        for t in COMPARED
    ]


def incremental_path() -> tuple[dict, dict]:
    """Batch 1, build, batch 2, build, then build again with nothing new."""
    with running("incremental", fresh=True) as port:
        load(connect(port), 1)
        dbt("incremental", port, *BUILD, save_as="1_after_batch_1.txt")
    with running("incremental") as port:
        load(connect(port), 2)
        dbt("incremental", port, *BUILD, save_as="2_after_batch_2.txt")
        after_batch_2 = contents(connect(port))
    with running("incremental") as port:
        dbt("incremental", port, *BUILD)
        return after_batch_2, contents(connect(port))


def full_refresh_path() -> dict:
    """All the data at once, built from scratch in a separate warehouse; the unit tests run here too."""
    with running("full_refresh", fresh=True) as port:
        for batch in (1, 2):
            load(connect(port), batch)
        dbt("full_refresh", port, *BUILD, "--full-refresh")
    with running("full_refresh") as port:
        dbt("full_refresh", port, "test", "--select", "test_type:unit", save_as="3_unit_tests.txt")
        return contents(connect(port))


def verify() -> None:
    OUTPUT.mkdir(exist_ok=True)
    with ThreadPoolExecutor() as pool:
        incremental, full = pool.submit(incremental_path), pool.submit(full_refresh_path)
        after_batch_2, built_again = incremental.result()
        lines = ["Incremental (batch 1, then batch 2) against a full refresh on all the data:"]
        lines += compare(after_batch_2, full.result())
        lines += ["Built once more with no new data:"]
        lines += compare(after_batch_2, built_again)
    report = "\n".join(lines)
    print(report)
    (OUTPUT / "4_incremental_equals_full_refresh.txt").write_text(report + "\n")
    if "DIFFERENT" in report:
        raise SystemExit("the results differ")


def up() -> None:
    for batch in (1, 2):
        with running("up", fresh=batch == 1) as port:
            load(connect(port), batch)
            dbt("up", port, *BUILD)
    with running("up") as port:
        print(f"Running. In another terminal: SANDBOX_PORT={port} .venv/bin/dbt show --select daily_revenue")
        with contextlib.suppress(KeyboardInterrupt):
            while True:
                time.sleep(1)


if __name__ == "__main__":
    commands = {"install": install, "verify": verify, "up": up}
    if len(sys.argv) != 2 or sys.argv[1] not in commands:
        raise SystemExit(__doc__)
    commands[sys.argv[1]]()
