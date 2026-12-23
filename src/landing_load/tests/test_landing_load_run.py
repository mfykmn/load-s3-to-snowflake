from __future__ import annotations

import sys
from pathlib import Path

import pytest
from snowflake.connector.errors import ProgrammingError

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

from landing_load import LandingLoad, LandingLoadError, LandingLoadOptions, SnowflakeConfig  # noqa: E402
from landing_load.main import main  # noqa: E402

LANDING = "DB.S.STG_T"
DDL_TABLE = "DB.S.DDL"


class FakeSnowflake:
    """LIST / 取り込み済み判定 / COPY INTO に応答するスタブ"""

    def __init__(
        self, staged: list[str] | None = None, loaded: list[str] | None = None, fail_on: str | None = None
    ) -> None:
        self.staged = staged or []
        self.loaded = loaded or []
        self.fail_on = fail_on
        self.copied: list[str] = []
        self.queries: list[str] = []
        self.connected = False
        self.connect_count = 0

    def connect(self) -> None:
        self.connected = True
        self.connect_count += 1

    def close(self) -> None:
        self.connected = False

    def execute_query(self, query: str) -> list[dict]:
        assert self.connected, "接続前にクエリを実行した"
        self.queries.append(query)
        q = query.strip()
        if q.startswith("LIST"):
            return [{"name": f"s3://bucket/{p}"} for p in self.staged]
        if q.startswith("SELECT DISTINCT __SOURCE_FILE"):
            return [{"F": p} for p in self.loaded]
        if q.startswith("COPY INTO") and "FILES = (" in q:
            path = q.split("FILES = ('")[1].split("')")[0]
            if path == self.fail_on:
                raise ProgrammingError("type mismatch")
            self.copied.append(path)
            return [{"file": path, "status": "LOADED", "rows_loaded": 2}]
        if q.startswith("COPY INTO") and DDL_TABLE in q:
            return [
                {"file": "s3://bucket/ddl/a.jsonl.gz", "status": "LOADED", "rows_loaded": 3},
                {"file": "ddl/b.jsonl.gz", "status": "LOAD_SKIPPED", "rows_loaded": 0},
            ]
        return []


def _loader(fake: FakeSnowflake, **kw) -> LandingLoad:
    loader = LandingLoad(LandingLoadOptions(**kw), SnowflakeConfig(account="a", user="u", password="p"))
    loader.client = fake
    return loader


def test_options_default_values() -> None:
    options = LandingLoadOptions()
    assert options.stage == "KAFKA_DB.KAFKA_SCHEMA.COMMON_STAGE"
    assert options.dry_run is False


def test_run_copies_pending_files_one_by_one_in_name_order() -> None:
    fake = FakeSnowflake(
        staged=[
            "prefix/dt=20260102/20260102000000000-b.jsonl.gz",
            "prefix/dt=20260101/20260101000000000-a.jsonl.gz",
            "prefix/dt=20260101/20260101120000000-c.jsonl.gz",
        ],
        loaded=["prefix/dt=20260101/20260101000000000-a.jsonl.gz"],
    )
    result = _loader(fake).run(s3_prefix="prefix", landing_table=LANDING)

    assert fake.copied == [
        "prefix/dt=20260101/20260101120000000-c.jsonl.gz",
        "prefix/dt=20260102/20260102000000000-b.jsonl.gz",
    ]
    assert result == {
        "landing_table": LANDING,
        "s3_prefix": "prefix",
        "files_listed": 3,
        "files_pending": 2,
        "files_loaded": fake.copied,
        "rows_loaded": 4,
    }
    assert not fake.connected, "run の後に接続を閉じていない"


def test_run_creates_landing_table_with_deleted_flag_before_copy() -> None:
    fake = FakeSnowflake()
    _loader(fake).run(s3_prefix="prefix", landing_table=LANDING)
    assert fake.queries[0].strip().startswith(f"CREATE TABLE IF NOT EXISTS {LANDING}")
    assert "__DELETED                  VARCHAR" in fake.queries[0]
    assert "ENABLE_SCHEMA_EVOLUTION = TRUE" in fake.queries[0]


def test_run_stops_at_first_failed_file_and_reports_progress() -> None:
    fake = FakeSnowflake(
        staged=[
            "prefix/dt=20260101/20260101000000000-a.jsonl.gz",
            "prefix/dt=20260101/20260101000000001-b.jsonl.gz",
            "prefix/dt=20260101/20260101000000002-c.jsonl.gz",
        ],
        fail_on="prefix/dt=20260101/20260101000000001-b.jsonl.gz",
    )
    with pytest.raises(LandingLoadError, match="20260101000000001-b") as exc:
        _loader(fake).run(s3_prefix="prefix", landing_table=LANDING)

    assert fake.copied == ["prefix/dt=20260101/20260101000000000-a.jsonl.gz"]
    assert exc.value.files_loaded == fake.copied
    assert not fake.connected, "失敗しても接続を閉じる"


def test_run_uses_stage_and_escaped_pattern() -> None:
    fake = FakeSnowflake()
    _loader(fake, stage="DB.S.MY_STAGE").run(s3_prefix="/prefix/", landing_table=LANDING)
    list_sql = next(q for q in fake.queries if q.startswith("LIST"))
    assert list_sql.startswith("LIST @DB.S.MY_STAGE/prefix/ ")
    assert r"\\.jsonl\\.gz" in list_sql


def test_run_requires_arguments() -> None:
    with pytest.raises(ValueError, match="s3_prefix"):
        _loader(FakeSnowflake()).run(s3_prefix="", landing_table=LANDING)


def test_run_dry_run_returns_sql_without_connecting() -> None:
    fake = FakeSnowflake()
    result = _loader(fake, dry_run=True).run(s3_prefix="prefix", landing_table=LANDING)
    assert fake.connect_count == 0
    assert any("COPY INTO" in s for s in result["sql"])
    assert result["files_loaded"] == []


def test_load_ddl_creates_compaction_compatible_table_and_reports_loaded_files() -> None:
    fake = FakeSnowflake()
    result = _loader(fake).load_ddl(s3_prefix="sqlserver-cdc-DDL", ddl_table=DDL_TABLE)

    create = fake.queries[0]
    # Compaction の SnowflakeFetcher が読む列
    for col in ("RECORD_METADATA", "TABLECHANGES", "SOURCE", "DATABASENAME", "TS_MS", "DDL ", "SCHEMANAME"):
        assert col in create, col
    assert "/sqlserver-cdc-DDL/" in fake.queries[1]
    assert result == {
        "ddl_table": DDL_TABLE,
        "s3_prefix": "sqlserver-cdc-DDL",
        "files_loaded": ["ddl/a.jsonl.gz"],
        "rows_loaded": 3,
    }
    assert not fake.connected


def test_cli_dry_run_prints_sql_and_needs_no_credentials(capsys, monkeypatch) -> None:
    for name in ("SNOWFLAKE_ACCOUNT", "SNOWFLAKE_USER", "SNOWFLAKE_PASSWORD"):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr("landing_load.main.load_dotenv", lambda: None)

    code = main(
        [
            "--ddl-s3-prefix", "sqlserver-cdc-DDL", "--ddl-table", DDL_TABLE,
            "--landing-s3-prefix", "prefix", "--landing-table", LANDING,
            "--dry-run",
        ]
    )
    out = capsys.readouterr().out
    assert code == 0
    assert out.index(f"CREATE TABLE IF NOT EXISTS {DDL_TABLE}") < out.index(
        f"CREATE TABLE IF NOT EXISTS {LANDING}"
    ), "DDL を先に取り込む"


def test_cli_requires_pairs(monkeypatch) -> None:
    monkeypatch.setattr("landing_load.main.load_dotenv", lambda: None)
    with pytest.raises(SystemExit):
        main(["--landing-s3-prefix", "prefix", "--dry-run"])
