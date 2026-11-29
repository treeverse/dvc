from typing import TYPE_CHECKING, Any

from rich.table import Table as RichTable

if TYPE_CHECKING:
    from rich.console import Console
    from rich.table import Column


class Table(RichTable):
    def add_column(self, *args: Any, collapse: bool = False, **kwargs: Any) -> None:
        super().add_column(*args, **kwargs)
        self.columns[-1].collapse = collapse  # type: ignore[attr-defined]

    def collapse_columns(self, console: "Console", max_width: int) -> None:
        """Collapse optional columns from the right before Rich lays out the table."""
        collapsible = [
            i
            for i, column in enumerate(self.columns)
            if getattr(column, "collapse", False)
        ]
        if not collapsible:
            return

        options = console.options.update_width(max_width)
        widths = [
            self._measure_column(console, options, column).maximum
            for column in self.columns
        ]
        width = sum(widths) + self._extra_width
        separator_width = 1 if self.box else 0
        collapsed: set[int] = set()
        for i in reversed(collapsible):
            if width <= max_width:
                break

            width -= widths[i] + separator_width
            collapsed.add(i)

        if not collapsed:
            return

        visible: list[Column] = []
        for i, column in enumerate(self.columns):
            if i in collapsed:
                # Use spare space for one ellipsis per run of hidden columns.
                marker_width = 1 + self._get_padding_width(i) + separator_width
                if i - 1 in collapsed or width + marker_width > max_width:
                    continue
                width += marker_width
                column.header = "…"
                column._cells = ["…"] * self.row_count
                column.width = 1
            column._index = len(visible)
            visible.append(column)
        self.columns = visible
