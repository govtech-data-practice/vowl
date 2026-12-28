"""Text check reference: ODCS ``type: text`` quality entries.

A text check is a written description of a rule, for people to read. vowl
does not run it. It gets its own reference type, apart from
``UnsupportedCheckReference``, so it is not mistaken for a contract error
and later work (reports, an executor that reads the text) has a place to
hook in.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from .check_reference_base import CheckReference, ColumnCheckMixin, TableCheckMixin

if TYPE_CHECKING:
    from vowl.executors.base import CheckResult

TEXT_CHECK_MESSAGE = "Not run: type 'text' is a description for people, and vowl does not run text checks."


class TextCheckReference(CheckReference):
    """Base for ``type: text`` quality checks.

    Adapters turn these into ``ERROR`` results before dispatch, with
    :data:`TEXT_CHECK_MESSAGE` as the details, so no executor sees them.
    """

    def get_execution_engine(self) -> str:
        return "text"

    def get_description(self) -> str | None:
        """Return the rule's written description, if any."""
        return self.get_check().get("description")

    def build_text_result(self) -> CheckResult:
        """Build the ``ERROR`` result that stands in for the check."""
        return self.build_error_result(error_message=TEXT_CHECK_MESSAGE, execution_time_ms=0)


class TextTableCheckReference(TableCheckMixin, TextCheckReference):
    """Table-level text check."""


class TextColumnCheckReference(ColumnCheckMixin, TextCheckReference):
    """Column-level text check."""


__all__ = [
    "TEXT_CHECK_MESSAGE",
    "TextCheckReference",
    "TextColumnCheckReference",
    "TextTableCheckReference",
]
