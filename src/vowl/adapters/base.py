from __future__ import annotations

import warnings
from abc import ABC
from collections import defaultdict
from typing import TYPE_CHECKING

import pyarrow as pa

from vowl.contracts.check_reference_base import safe_result_metadata

if TYPE_CHECKING:
    from vowl.contracts.check_reference import CheckReference
    from vowl.executors.base import BaseExecutor, CheckResult


class BaseAdapter(ABC):  # noqa: B024
    """
    Abstract base class for Adapters.

    Adapters provide connectivity and context for accessing data sources.
    They encapsulate connection details and can be shared across multiple
    Executors (1:N relationship from Adapter to Executors).

    Subclasses should implement adapter-specific connection logic and
    expose methods for executors to interact with the data source.
    """

    def __init__(self, executors: dict[str, type[BaseExecutor]] | None = None) -> None:
        """
        Initialize the adapter.

        Args:
            executors: Optional mapping of engine names to executor classes.
                       If None, an empty registry is created.
        """
        self._executors: dict[str, type[BaseExecutor]] = executors.copy() if executors else {}
        self.max_failed_rows: int = -1
        self.use_try_cast: bool = True

    def get_executors(self) -> dict[str, type[BaseExecutor]]:
        """
        Get the mapping of engine names to executor classes.

        Returns:
            Dict mapping engine name strings (e.g., "sql", "dbt")
            to executor classes that can handle those engines.
        """
        return self._executors.copy()

    def set_executors(self, executors: dict[str, type[BaseExecutor]]) -> None:
        """
        Replace the entire executor configuration.

        Args:
            executors: Dict mapping engine name strings to executor classes.
        """
        self._executors = executors.copy()

    def _get_executor(self, engine: str) -> BaseExecutor:
        """
        Create an executor instance for an engine.

        Args:
            engine: The execution engine name (e.g., "sql", "dbt").

        Returns:
            A new executor instance.

        Raises:
            NotImplementedError: If no executor is registered for the engine.
        """
        executor_class: type[BaseExecutor] | None = self._executors.get(engine)
        if executor_class is None:
            raise NotImplementedError(self._no_executor_message(engine))
        return executor_class(self)

    def _no_executor_message(self, engine: str) -> str:
        """Return the unsupported-engine message for *engine*."""
        available = ", ".join(sorted(self._executors.keys())) or "none"
        return f"{type(self).__name__} has no executor registered for engine '{engine}'. Available engines: {available}"

    def get_total_rows(self, schema_name: str, max_rows: int = -1) -> int:
        """Get total row count for a table. Subclasses should override."""
        warnings.warn(
            f"{type(self).__name__} does not implement get_total_rows. Returning 0.",
            UserWarning,
            stacklevel=2,
        )
        return 0

    def test_connection(self, table_name: str) -> str | None:
        """
        Test whether the adapter can connect and access a table.

        Subclasses should override this for real connectivity checks.

        Args:
            table_name: Logical or physical table name to probe.

        Returns:
            None on success, or an error/status message on failure.
        """
        warnings.warn(
            f"{type(self).__name__} does not implement test_connection.",
            UserWarning,
            stacklevel=2,
        )
        return "not supported: test_connection is not implemented for this adapter"

    def is_compatible_with(self, other: BaseAdapter) -> bool:
        """Whether this adapter can execute queries jointly with *other*.

        Two adapters are compatible when a SQL query referencing tables
        from both can be executed directly on one of them without
        materializing data.  The default implementation returns ``False``;
        subclasses should override with backend-specific logic.

        Filter conditions should not affect the answer. When compatible
        adapters apply different filters to a join, the multi-source
        executor runs it on a copy from the adapter's
        ``with_filter_conditions(filters)`` method, if it has one, and
        otherwise copies the tables to a local DuckDB.
        """
        return False

    def export_table_as_arrow(self, schema_name: str) -> pa.Table:
        """
        Export a logical table as a PyArrow table for local materialization.

        Required for adapters that participate in multi-source mode 2
        (materialization into local DuckDB for cross-schema queries).

        Implementations should apply any adapter-owned retrieval logic
        needed for the exported table, including filter conditions if the
        adapter supports them.

        .. note::
            Mode 2 materialization currently assumes whole-table export
            into memory before registration in local DuckDB.  Adapter-side
            filtering is therefore important not just for query semantics
            but also for limiting exported data volume.  Chunked or
            streaming materialization is a potential future enhancement.

        Args:
            schema_name: The logical table name to export.

        Returns:
            A PyArrow Table containing the exported data.

        Raises:
            NotImplementedError: If the adapter does not support
                multi-source materialization.
        """
        raise NotImplementedError(
            f"{type(self).__name__} does not implement export_table_as_arrow. "
            "Multi-source materialization (mode 2) is not supported for this adapter."
        )

    def run_checks(
        self,
        check_refs: list[CheckReference],
    ) -> list[CheckResult]:
        """
        Execute data quality checks by dispatching to appropriate executors.

        Groups checks by their type, initializes the corresponding executor
        for each type, runs the checks, and aggregates all results.

        Args:
            check_refs: List of CheckReference objects to execute.

        Returns:
            List of CheckResult objects from all executed checks.

        Raises:
            ValueError: If a check type has no registered executor.
        """
        # Group check references by type
        from vowl.contracts.check_reference_custom import CustomCheckReference
        from vowl.contracts.check_reference_unsupported import UnsupportedCheckReference
        from vowl.executors.base import CheckResult, SQLExecutor

        all_results: list[CheckResult] = []
        refs_by_type: dict[str, list[CheckReference]] = defaultdict(list)
        for check_ref in check_refs:
            # Unsupported refs produce ERROR results immediately
            if isinstance(check_ref, UnsupportedCheckReference):
                all_results.append(
                    CheckResult(
                        check_name=check_ref.get_check_name(),
                        status="ERROR",
                        details=check_ref.error_message,
                        metadata=dict(check_ref.get_result_metadata()),
                        execution_time_ms=0,
                    )
                )
                continue
            engine = check_ref.get_execution_engine()
            executor_class = self._executors.get(engine)
            if (
                isinstance(check_ref, CustomCheckReference)
                and executor_class is not None
                and issubclass(executor_class, SQLExecutor)
            ):
                # A custom check's engine name can collide with a SQL executor
                # key (for example "sql"). SQL executors only run SQL check
                # references, so report the engine as unsupported.
                all_results.append(
                    CheckResult(
                        check_name=check_ref.get_check_name(),
                        status="ERROR",
                        details=self._no_executor_message(engine),
                        execution_time_ms=0,
                        metadata=safe_result_metadata(check_ref),
                    )
                )
                continue
            refs_by_type[engine].append(check_ref)

        # Process each engine
        for engine, type_refs in refs_by_type.items():
            executor = None
            try:
                executor = self._get_executor(engine)
                results = executor.run_batch_checks(type_refs)
                all_results.extend(results)
            except NotImplementedError as e:
                # Return error results for unsupported check types
                all_results.extend(
                    [
                        CheckResult(
                            check_name=ref.get_check_name(),
                            status="ERROR",
                            details=str(e),
                            execution_time_ms=0,
                            metadata=safe_result_metadata(ref),
                        )
                        for ref in type_refs
                    ]
                )
            except Exception:
                if executor is None:
                    raise
                # One check broke the whole batch. Run each alone so the
                # others keep their results and only the broken one errors.
                all_results.extend(self._run_checks_one_by_one(executor, type_refs))

        return all_results

    @staticmethod
    def _run_checks_one_by_one(executor: BaseExecutor, check_refs: list[CheckReference]) -> list[CheckResult]:
        """Run each check alone, turning a check that raises into an ERROR result."""
        from vowl.executors.base import CheckResult

        results: list[CheckResult] = []
        for ref in check_refs:
            try:
                results.extend(executor.run_batch_checks([ref]))
            except Exception as e:
                results.append(
                    CheckResult(
                        check_name=ref.get_check_name(),
                        status="ERROR",
                        details=f"Error executing check: {e}",
                        execution_time_ms=0,
                        metadata=safe_result_metadata(ref),
                    )
                )
        return results

    def run_arrow_query(self, sql: str) -> pa.Table:
        """Run a read-only query and return its rows as a PyArrow table.

        The row-quality component uses this to count failed rows inside the
        data source. Adapters that do not implement it get row counts by
        matching each check's failed rows onto the exported table instead.

        Raises:
            NotImplementedError: If the adapter does not support it.
        """
        raise NotImplementedError(f"{type(self).__name__} does not implement run_arrow_query.")

    def get_column_types(self, schema_name: str) -> dict:
        """Return the column names and data types of a table.

        Raises:
            NotImplementedError: If the adapter does not support it.
        """
        raise NotImplementedError(f"{type(self).__name__} does not implement get_column_types.")
