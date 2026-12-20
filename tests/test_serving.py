"""Export Gold -> PostgreSQL : format CSV des valeurs envoyées à COPY."""

from __future__ import annotations

from datetime import date, datetime

from fraudguard.gold.serving import _csv_value


def test_csv_values_match_postgres_copy_format():
    assert _csv_value(None) == "\\N"  # NULL
    assert _csv_value(16) == 16  # entier conservé (pas « 16.0 »)
    assert _csv_value(True) == "true" and _csv_value(False) == "false"
    assert _csv_value(date(2026, 11, 24)) == "2026-11-24"
    assert _csv_value(datetime(2026, 11, 24, 8, 5, 3)) == "2026-11-24T08:05:03.000000"
    assert _csv_value(0.25) == 0.25 and _csv_value("R03,R06") == "R03,R06"
