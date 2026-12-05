"""Query executor abstraction for Lakebench benchmarks.

Provides a protocol for executing SQL queries against different engines
(Trino, Spark Thrift Server, DuckDB) via ``kubectl exec``.

Usage::

    from lakebench.benchmark.executor import get_executor

    executor = get_executor(config, namespace)
    result = executor.execute_query("SELECT 1", timeout=30)

Executor implementations live in ``lakebench.modules.query_engines.*``;
``get_executor`` imports them here.
"""

from __future__ import annotations

import logging
from typing import TYPE_CHECKING, Protocol

if TYPE_CHECKING:
    from lakebench.config.schema import LakebenchConfig

logger = logging.getLogger(__name__)

# QueryExecutorResult lives in result.py to break circular imports
# (module executors import it, and this file re-imports them).
from lakebench.benchmark.result import QueryExecutorResult  # noqa: E402


class QueryExecutor(Protocol):
    """Protocol for query engine executors."""

    catalog_name: str

    def execute_query(self, sql: str, timeout: int = 300) -> QueryExecutorResult: ...

    def query_rows(self, sql: str, timeout: int = 300) -> list[list[str | None]]:
        """Run *sql* and return its data rows as cell-string lists (an empty
        or NULL cell as None), raising on failure. The scoring assembler's
        transport. Engines that cannot score (duckdb, none) need not implement
        it; financial is refused on them at config load."""
        ...

    def engine_name(self) -> str: ...

    def health_check(self) -> bool: ...

    def flush_cache(self) -> None: ...

    def adapt_query(self, sql: str) -> str: ...


from lakebench.modules.query_engines.duckdb.executor import DuckDBExecutor  # noqa: E402
from lakebench.modules.query_engines.spark_thrift.executor import SparkThriftExecutor  # noqa: E402
from lakebench.modules.query_engines.trino.executor import TrinoExecutor  # noqa: E402


def _unity_rest_uri(config: LakebenchConfig, namespace: str) -> str:
    """The Iceberg REST endpoint of the deployment's Unity Catalog."""
    port = config.architecture.catalog.unity.port
    return (
        f"http://lakebench-unity.{namespace}.svc.cluster.local:{port}/api/2.1/unity-catalog/iceberg"
    )


def get_executor(config: LakebenchConfig, namespace: str | None = None) -> QueryExecutor:
    """Factory: return the appropriate QueryExecutor for the configured engine.

    Pins the process to the config's cluster context first, so a
    current-context switch does not move the queries: every query runs as a
    ``kubectl exec`` subprocess, and without an active target each one would
    read the kubeconfig's current context afresh.
    """
    from kubernetes.config import ConfigException

    from lakebench.k8s.target import pin_command

    try:
        pin_command(config)
    except ConfigException as e:
        raise ValueError(f"cannot pin the cluster context: {e}") from e
    ns = namespace or config.get_namespace()
    engine_type = config.architecture.query_engine.type.value
    table_format = config.architecture.table_format.type.value
    kube_context = config.platform.kubernetes.context or None

    if engine_type == "trino":
        catalog = config.architecture.query_engine.trino.catalog_name
        return TrinoExecutor(
            namespace=ns,
            catalog_name=catalog,
            table_format=table_format,
            kube_context=kube_context,
        )
    elif engine_type == "spark-thrift":
        if table_format == "delta":
            catalog = "spark_catalog"
        else:
            catalog = config.architecture.query_engine.spark_thrift.catalog_name
        return SparkThriftExecutor(
            namespace=ns,
            catalog_name=catalog,
            kube_context=kube_context,
        )
    elif engine_type == "duckdb":
        s3 = config.platform.storage.s3
        catalog = config.architecture.query_engine.duckdb.catalog_name
        catalog_type = config.architecture.catalog.type.value
        tables = config.architecture.tables
        return DuckDBExecutor(
            namespace=ns,
            catalog_name=catalog,
            s3_endpoint=s3.endpoint,
            s3_region=s3.region,
            s3_path_style=s3.path_style,
            s3_buckets={
                "silver": s3.buckets.silver,
                "gold": s3.buckets.gold,
            },
            # The C360 tables only: the financial workload is refused on
            # duckdb at config load.
            table_names={"silver": tables.silver, "gold": tables.gold},
            table_format=table_format,
            catalog_type=catalog_type,
            kube_context=kube_context,
            catalog_uri=_unity_rest_uri(config, ns) if catalog_type == "unity" else "",
        )
    elif engine_type == "none":
        raise ValueError("Cannot run queries without a query engine (type=none)")
    else:
        raise ValueError(f"Unknown query engine type: {engine_type}")
