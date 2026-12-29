"""Runs dbt and reads which nodes failed."""

import json
import os
import subprocess
import sys
from pathlib import Path

from pipelinedoco.adapters import warehouse
from pipelinedoco.core.contracts import NodeResult

TIMEOUT_SECONDS = 120


def build(project_dir: Path, db_path: Path, work_dir: Path) -> list[NodeResult]:
    """Build and test every model. Returns the failed nodes in the order dbt reported them."""
    results_file = work_dir / "target" / "run_results.json"
    results_file.unlink(missing_ok=True)
    # Models can read any variable through env_var(), so dbt gets no secrets.
    env = {name: os.environ[name] for name in ("PATH", "HOME") if name in os.environ} | {
        "DOCO_DUCKDB_PATH": str(db_path),
        "DBT_PROFILES_DIR": str(project_dir),
        "DBT_TARGET_PATH": str(work_dir / "target"),
        "DBT_LOG_PATH": str(work_dir / "logs"),
        "PYTHON_DOTENV_DISABLED": "1",  # dbt would load the secrets back from .env
    }
    dbt = str(Path(sys.executable).with_name("dbt"))
    try:
        process = subprocess.run(  # noqa: S603 - fixed command, no shell
            [dbt, "build", "--no-use-colors", "--project-dir", str(project_dir)],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
            timeout=TIMEOUT_SECONDS,
        )
    except subprocess.TimeoutExpired:
        message = f"dbt build timed out after {TIMEOUT_SECONDS} seconds"
        return [NodeResult(node="dbt", kind="model", message=message)]
    print(process.stdout, file=sys.stderr)

    results = json.loads(results_file.read_text())["results"] if results_file.exists() else []
    failures = [
        NodeResult(
            node=result["unique_id"].split(".")[2],
            kind="test" if result["unique_id"].startswith("test.") else "model",
            message=result["message"] or result["status"],
            # dbt only counts the rows. Only tests get the status "fail".
            sample=warehouse.first_rows(db_path, result["compiled_code"])
            if result["status"] == "fail" and result["compiled_code"]
            else "",
        )
        for result in results
        if result["status"] in ("error", "fail", "runtime error")
    ]
    if process.returncode and not failures:
        last_lines = "\n".join(process.stdout.strip().splitlines()[-20:])
        message = last_lines or f"dbt exited with code {process.returncode}"
        failures.append(NodeResult(node="dbt", kind="model", message=message))
    return failures
