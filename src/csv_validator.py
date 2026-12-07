"""Validate CSV structure and preserve original source values."""

import re
from pathlib import Path
from typing import Iterator, Sequence


_FIELD = r'(?:[^",\r\n]*|"(?:[^"]|"")*")'
_RECORD = re.compile(rf'{_FIELD}(?:,{_FIELD})*')
_FIELDS = re.compile(rf'({_FIELD})(?:,|$)')


def parse_record(record: str) -> tuple[str | None, ...]:
    """Parse a single CSV record without losing empty values."""

    if not _RECORD.fullmatch(record):
        raise ValueError("Invalid CSV syntax.")

    values = []

    for match in _FIELDS.finditer(record):
        # Ignore the extra zero-length match after a nonempty field.
        if match.start() == len(record) and record and not record.endswith(","):
            continue

        field = match.group(1)

        if field.startswith('"'):
            values.append(field[1:-1].replace('""', '"'))
        else:
            values.append(field if field else None)

    return tuple(values)


def iter_csv_records(
    file_path: str | Path,
    expected_columns: Sequence[str],
) -> Iterator[tuple[str | None, ...]]:
    """Yield structurally validated source records."""

    path = Path(file_path)
    columns = tuple(expected_columns)

    with path.open("r", encoding="utf-8", newline="") as file:
        header = file.readline()

        if not header:
            raise ValueError(f"{path.name}: Empty source file.")

        if parse_record(header.rstrip("\r\n")) != columns:
            raise ValueError(f"{path.name}: Source header mismatch.")

        for line_number, line in enumerate(file, start=2):
            try:
                values = parse_record(line.rstrip("\r\n"))
            except ValueError as exc:
                raise ValueError(
                    f"{path.name}:{line_number}: {exc}"
                ) from exc

            if len(values) != len(columns):
                raise ValueError(
                    f"{path.name}:{line_number}: "
                    f"Expected {len(columns)} fields, "
                    f"received {len(values)}."
                )

            yield values


def validate_csv(
    file_path: str | Path,
    expected_columns: Sequence[str],
) -> int:
    """Validate CSV structure and return the data record count."""

    return sum(
        1 for _ in iter_csv_records(file_path, expected_columns)
    )