"""DuckDB query executor for Lakebench benchmarks.

Executes SQL queries via ``kubectl exec`` into the DuckDB pod
using a Python one-liner with the duckdb module.
"""

from __future__ import annotations

import logging
import re
import subprocess
import time
import uuid

from lakebench.benchmark.result import (
    QueryExecutorResult,
    last_json_line,
    summarise_engine_error,
)
from lakebench.modules.query_engines import PodExecutor, call_args_end

logger = logging.getLogger(__name__)

# The in-pod Python process ends itself this many seconds before the client
# gives up. Killing the local ``kubectl exec`` on a client timeout leaves the
# process (and its DuckDB query, memory and S3 reads) running in the pod.
# SIGALRM with its default action terminates the process even inside a
# long C call, where a Python-level handler would never run.
SERVER_TIMEOUT_MARGIN_SECONDS = 5
_SIGALRM_EXIT_CODES = (-14, 142)  # killed by signal 14, as seen locally / via kubectl

# Python statement that turns ``rel`` (a DuckDB relation, or None for a
# statement with no result) into ``rows``. Spark writes TIMESTAMP columns as
# Iceberg timestamptz, and DuckDB can only hand a TIMESTAMP WITH TIME ZONE
# back to Python through pytz, which the query pod does not install, so a
# query returning one would fail after it had finished running. The cast to
# text happens inside DuckDB instead; positional references keep duplicate or
# quoted column names intact, and a projection does not disturb the query's
# ORDER BY.
FETCH_ROWS = (
    "cols = [('CAST(#%d AS VARCHAR)' if 'TIME ZONE' in str(t) else '#%d') % (i + 1) "
    "for i, t in enumerate(rel.types)] if rel is not None else []; "
    "rel = rel.project(', '.join(cols)) if any(c.startswith('CAST') for c in cols) else rel; "
    "rows = rel.fetchall() if rel is not None else []"
)

# Session settings every DuckDB query runs with. The progress bar goes to
# stdout even when it is a pipe, once a query passes 2 s, and would push the
# JSON payload off the last line. The zone pins timestamptz rendering and
# date arithmetic.
SESSION_SETTINGS = (
    "conn.execute('SET enable_progress_bar = false'); conn.execute(\"SET TimeZone = 'UTC'\")"
)


class DuckDBExecutor(PodExecutor):
    """Executes queries via ``kubectl exec`` into the DuckDB pod."""

    pod_component = "duckdb"
    pod_label = "DuckDB"

    def __init__(
        self,
        namespace: str,
        catalog_name: str,
        s3_endpoint: str = "",
        s3_region: str = "us-east-1",
        s3_path_style: bool = True,
        s3_buckets: dict[str, str] | None = None,
        table_names: dict[str, str] | None = None,
        table_format: str = "iceberg",
        catalog_type: str = "hive",
        kube_context: str | None = None,
        catalog_uri: str = "",
    ):
        self.namespace = namespace
        self.catalog_name = catalog_name
        self.table_format = table_format
        self.catalog_type = catalog_type
        # Iceberg REST endpoint a Unity session attaches (empty for the others).
        self.catalog_uri = catalog_uri
        self.s3_endpoint = s3_endpoint
        self.s3_region = s3_region
        self.s3_path_style = s3_path_style
        self.s3_buckets = s3_buckets or {}
        self.table_names = table_names or {}
        self.kube_context = kube_context or None
        self._pod: str | None = None
        # Read bytes captured inline per query, keyed by a per-query source id;
        # query_io() returns these so the storage I/O plumbing is shared with
        # the other engines. Each query runs in a fresh DuckDB session, so the
        # bytes are exactly this query's.
        self._io: dict[str, dict[str, float | int | None]] = {}

    def engine_name(self) -> str:
        return "duckdb"

    def _attach_catalog(self) -> str:
        """Python that attaches the Unity catalog under its configured name, so a
        query's ``catalog.namespace.table`` resolves through the catalog and no
        table path is guessed. Unity places tables at generated paths. Credential
        delegation is off: Unity vends the endpoint and no keys, and with the
        default DuckDB then reads data with no credentials and gets HTTP 403."""
        if self.catalog_type != "unity":
            return ""
        # Leads with "; ": SESSION_SETTINGS ends on a statement with no separator.
        return (
            f"; conn.execute(\"ATTACH '{self.catalog_name}' AS {self.catalog_name} "
            f"(TYPE iceberg, ENDPOINT '{self.catalog_uri}', AUTHORIZATION_TYPE 'none', "
            "ACCESS_DELEGATION_MODE 'none')\")"
        )

    def _build_python_script(self, sql: str, timeout: int | None = None) -> str:
        """Build a Python one-liner that executes SQL via duckdb.

        With *timeout*, the process terminates itself (SIGALRM) a few seconds
        before the client timeout so no orphan outlives it in the pod.
        """
        sql = " ".join(sql.split())
        escaped_sql = sql.replace("'", "\\'")
        alarm = (
            f"import signal; signal.alarm({max(1, int(timeout) - SERVER_TIMEOUT_MARGIN_SECONDS)}); "
            if timeout
            else ""
        )
        setup = (
            f"{alarm}"
            "import duckdb, json, os; "
            "conn = duckdb.connect(); "
            # The extensions are the deployment's pre-fetched files; a missing
            # one errors instead of downloading from extensions.duckdb.org.
            "conn.execute('SET autoinstall_known_extensions=false'); "
            f"conn.load_extension('{'delta' if self.table_format == 'delta' else 'iceberg'}'); "
            "conn.load_extension('httpfs'); "
            f"conn.execute(\"SET s3_endpoint='{self.s3_endpoint.replace('http://', '').replace('https://', '')}'\"); "
            f"conn.execute(\"SET s3_region='{self.s3_region}'\"); "
            f"conn.execute(\"SET s3_url_style='{'path' if self.s3_path_style else 'vhost'}'\"); "
            f'conn.execute("SET s3_use_ssl={"true" if self.s3_endpoint.startswith("https://") else "false"}"); '
            "conn.execute(\"SET s3_access_key_id='\" + os.environ['AWS_ACCESS_KEY_ID'] + \"'\"); "
            "conn.execute(\"SET s3_secret_access_key='\" + os.environ['AWS_SECRET_ACCESS_KEY'] + \"'\"); "
            "conn.execute('SET unsafe_enable_version_guessing = true'); "
            f"{SESSION_SETTINGS}"
            f"{self._attach_catalog()}"
        )
        # A real multi-line script (passed via ``python -c`` as one argv, so the
        # newlines are preserved). Count the bytes this query reads from S3: the
        # httpfs filesystem log records one READ row per range request, and the
        # S3FileSystem READ bytes are the real transfer, with pruning reflected.
        # The logging is wrapped so an older DuckDB without the logging framework
        # still runs the query and simply reports s3_read_bytes as null.
        return (
            f"{setup}\n"
            "io_read = None\n"
            "try:\n"
            "    conn.execute(\"CALL enable_logging('FileSystem')\")\n"
            "except Exception:\n"
            "    pass\n"
            f"rel = conn.sql('{escaped_sql}')\n"
            f"{FETCH_ROWS}\n"
            "try:\n"
            "    io_read = conn.execute(\"SELECT sum(bytes) FROM duckdb_logs_parsed('FileSystem')"
            " WHERE op='READ' AND fs='S3FileSystem'\").fetchone()[0]\n"
            "except Exception:\n"
            "    io_read = None\n"
            "print(json.dumps({'rows': len(rows),"
            " 's3_read_bytes': (int(io_read) if io_read is not None else None),"
            " 'data': [str(r) for r in rows[:100]]}))"
        )

    def execute_query(self, sql: str, timeout: int = 300) -> QueryExecutorResult:
        pod = self._discover_pod()
        source = f"lakebench-{uuid.uuid4().hex[:16]}"
        start_epoch = time.time()
        script = self._build_python_script(sql, timeout=timeout)
        cmd = [
            *self._kubectl_prefix(),
            "exec",
            pod,
            "-n",
            self.namespace,
            "--",
            "python",
            "-c",
            script,
        ]

        start = time.monotonic()
        try:
            result = subprocess.run(
                cmd,
                capture_output=True,
                text=True,
                timeout=timeout,
            )
            elapsed = time.monotonic() - start
        except subprocess.TimeoutExpired:
            elapsed = time.monotonic() - start
            return QueryExecutorResult(
                sql=sql,
                engine="duckdb",
                duration_seconds=elapsed,
                rows_returned=0,
                raw_output="",
                error=f"Query timed out ({timeout}s)",
                timed_out=True,
            )

        if result.returncode != 0:
            # kubectl exec reports the remote exit on stderr ("command
            # terminated with exit code 142"), so the code alone decides.
            pod_timed_out = result.returncode in _SIGALRM_EXIT_CODES
            if pod_timed_out:
                error = f"Query timed out ({timeout}s, ended in the pod)"
            else:
                error = summarise_engine_error(result.stderr or "")
            return QueryExecutorResult(
                sql=sql,
                engine="duckdb",
                duration_seconds=elapsed,
                rows_returned=0,
                raw_output=result.stdout or "",
                error=error,
                timed_out=pod_timed_out,
            )

        output = result.stdout.strip()
        payload = last_json_line(output)
        if payload is None or not isinstance(payload.get("rows"), int):
            # Never count lines instead: a progress bar would read as rows.
            return QueryExecutorResult(
                sql=sql,
                engine="duckdb",
                duration_seconds=elapsed,
                rows_returned=0,
                raw_output=output,
                error="Query produced no readable result payload",
            )

        read_bytes = payload.get("s3_read_bytes")
        self._io[source] = {
            "read_bytes": int(read_bytes) if isinstance(read_bytes, (int, float)) else None,
            "write_bytes": 0,
            "start": start_epoch,
            "end": time.time(),
        }
        return QueryExecutorResult(
            sql=sql,
            engine="duckdb",
            duration_seconds=elapsed,
            rows_returned=payload["rows"],
            raw_output=output,
            engine_source=source,
        )

    def query_io(self, sources: list[str]) -> dict[str, dict[str, float | int | None]]:
        """Read bytes captured inline for each query's source id. S3FileSystem
        READ bytes from the httpfs filesystem log, so actual bytes transferred
        (with pruning). write_bytes is 0: benchmark queries do not write."""
        return {s: self._io[s] for s in sources if s in self._io}

    def query_rows(self, sql: str, timeout: int = 300) -> list[list[str | None]]:
        """Not supported: financial scoring (the only caller) runs on Trino,
        which config load enforces (duckdb is refused for financial)."""
        raise NotImplementedError("financial scoring runs on Trino, not duckdb")

    def flush_cache(self) -> None:
        """DuckDB has no persistent cache between connections."""
        pass

    def adapt_query(self, sql: str) -> str:
        """Rewrite Trino SQL to DuckDB dialect."""
        # A Unity session has the catalog attached, so table names stay as written.
        for layer, fq_name in {} if self.catalog_type == "unity" else self.table_names.items():
            bucket = self.s3_buckets.get(layer, "")
            if not bucket or not fq_name:
                continue
            parts = fq_name.split(".", 1)
            if len(parts) != 2:
                continue
            namespace, table = parts
            catalog_ref = f"{self.catalog_name}.{fq_name}"
            # Hive: tables at s3://bucket/warehouse/namespace.db/table
            # Polaris: tables at s3://bucket/namespace/table
            if self.catalog_type == "polaris":
                warehouse_path = f"s3://{bucket}/{namespace}/{table}"
            else:
                warehouse_path = f"s3://{bucket}/warehouse/{namespace}.db/{table}"
            if self.table_format == "delta":
                scan_expr = f"delta_scan('{warehouse_path}')"
            else:
                scan_expr = f"iceberg_scan('{warehouse_path}', allow_moved_paths := true)"
            sql = sql.replace(catalog_ref, scan_expr)

        sql = self._rewrite_date_add(sql)
        sql = self._rewrite_date_diff(sql)
        return sql

    @staticmethod
    def _rewrite_date_diff(sql: str) -> str:
        """Rewrite Trino ``DATE_DIFF(...)`` to DuckDB ``DATEDIFF(...)``."""
        return re.sub(r"\bDATE_DIFF\s*\(", "DATEDIFF(", sql, flags=re.IGNORECASE)

    @staticmethod
    def _rewrite_date_add(sql: str) -> str:
        """Rewrite Trino ``date_add('month', N, expr)`` to ``(expr + INTERVAL N MONTH)``."""
        pattern = re.compile(r"date_add\(\s*'(\w+)'\s*,\s*(\d+)\s*,\s*", re.IGNORECASE)
        m = pattern.search(sql)
        if not m:
            return sql
        unit = m.group(1).upper()
        n = m.group(2)
        start = m.end()
        i = call_args_end(sql, start)
        if i is None:
            return sql
        expr = sql[start : i - 1]
        replacement = f"({expr} + INTERVAL {n} {unit})"
        return sql[: m.start()] + replacement + sql[i:]
