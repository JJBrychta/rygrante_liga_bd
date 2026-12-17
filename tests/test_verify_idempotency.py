"""Replay checks that run without Docker, Java or a real landing dataset."""

import json
import sys
from unittest.mock import Mock, call

import pytest

from scripts import verify_idempotency as replay


@pytest.mark.parametrize("table", sorted(replay.REQUIRED))
def test_growth_in_any_table_fails(table, capsys):
    counts = dict.fromkeys(replay.REQUIRED, 0)
    assert not replay.compare(counts, {**counts, table: 2})
    assert any(
        line.startswith(table + " ") and line.endswith("+2")
        for line in capsys.readouterr().out.splitlines()
    )


def test_missing_empty_and_extra_tables(capsys):
    counts = dict.fromkeys(replay.REQUIRED, 0)
    assert replay.compare(counts, counts)
    assert not replay.compare({}, {})
    extra = {**counts, "silver/new": 0}
    assert not replay.compare(counts, extra)
    assert not replay.compare(extra, counts)
    assert not replay.compare({**counts, "dq/dq_audit_results": 5}, counts)
    output = capsys.readouterr().out
    for label in ("MISSING", "ADDED", "REMOVED", "-5"):
        assert label in output


def test_snapshot_reads_delta_tables_only(tmp_path):
    spark = Mock()
    table = tmp_path / "silver/silver_clients"
    (table / "_delta_log").mkdir(parents=True)
    (table / "old.parquet").touch()
    (tmp_path / "silver/staging").mkdir()
    reader = spark.read.format.return_value
    reader.load.return_value.count.return_value = 7
    assert replay.snapshot(spark, tmp_path) == {"silver/silver_clients": 7}
    spark.read.format.assert_called_once_with("delta")
    reader.load.assert_called_once_with(str(table))


def test_seed_once_then_replay_both_dates(tmp_path, monkeypatch):
    spark = Mock()
    monkeypatch.setenv("LAKEHOUSE_ROOT", str(tmp_path))
    monkeypatch.setattr(replay, "get_spark_session", lambda name: spark)
    jobs = Mock()
    monkeypatch.setattr(replay.ingest_all, "ingest", jobs.ingest)
    monkeypatch.setattr(replay.transform_all, "transform", jobs.transform)
    monkeypatch.setattr(replay.gold_all, "build", jobs.build)
    counts = dict.fromkeys(replay.REQUIRED, 1)
    changed = {**counts, "bronze/employees": 2}
    jobs.snapshot.side_effect = [counts, changed, counts, counts]
    monkeypatch.setattr(replay, "snapshot", jobs.snapshot)
    days = ["2026-01-05", "2026-01-03"]
    monkeypatch.setattr(
        sys, "argv", ["verify", "--seed-through", "2026-01-09", "--batch-date", *days]
    )
    assert replay.main() == 1
    root = tmp_path / "_replay"

    def layers(dates):
        return [
            call.ingest(spark, list(replay.ingest_all.JOBS), dates, lakehouse_root=str(root)),
            call.transform(spark, list(replay.transform_all.JOBS), dates, str(root)),
        ]

    expected = layers(replay.ingest_all.date_range("2026-01-01", "2026-01-09"))
    for day, status in zip(days, ["failed", "passed"]):
        expected += (
            layers([day])
            + [
                call.build(spark, list(replay.gold_all.JOBS), day, str(root)),
                call.snapshot(spark, root),
            ]
        ) * 2
        report = json.loads((root / f"replay-{day}.json").read_text())
        assert report["status"] == status
        assert report["first"] == counts
        assert report["replay"] == (changed if status == "failed" else counts)
    assert jobs.mock_calls == expected
    spark.stop.assert_called_once()


def test_interrupted_replay_preserves_first_snapshot(tmp_path, monkeypatch):
    monkeypatch.setattr(replay, "run_layers", Mock(side_effect=[None, RuntimeError("stopped")]))
    monkeypatch.setattr(replay.gold_all, "build", Mock())
    monkeypatch.setattr(replay, "snapshot", Mock(return_value={"bronze/clients": 42}))
    with pytest.raises(RuntimeError, match="stopped"):
        replay.verify(Mock(), tmp_path, "2026-01-05")
    report = json.loads((tmp_path / "replay-2026-01-05.json").read_text())
    assert report["status"] == "incomplete"
    assert report["first"] == {"bronze/clients": 42}
    assert "replay" not in report
