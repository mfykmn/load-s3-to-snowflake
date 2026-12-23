from __future__ import annotations

import logging
import re
from dataclasses import dataclass
from typing import Any, Optional

from snowflake.connector.errors import ProgrammingError

from .config import Settings
from .snowflake_client import SnowflakeClient

logger = logging.getLogger(__name__)

# Camel の出力ファイル名 "<yyyyMMddHHmmssSSS>-<exchangeId>.jsonl.gz" にマッチするパターン。
# SQL 文字列リテラル内で '\\.' → 正規表現 '\.' になるよう、バックスラッシュを 2 つ入れる。
FILE_PATTERN = r".*/[0-9]{17}-[^/]*\\.jsonl\\.gz"


@dataclass
class SnowflakeConfig:
    account: str
    user: str
    warehouse: str = "COMPUTE_WH"
    password: Optional[str] = None
    private_key: Optional[str] = None
    private_key_path: Optional[str] = None
    private_key_passphrase: Optional[str] = None
    role: Optional[str] = None


@dataclass
class LandingLoadOptions:
    """LandingLoad の処理オプション（取り込むテーブルによらない設定）

    Attributes:
        stage: S3 を指す Snowflake の外部ステージ（database.schema.stage）。
            ステージ URL はバケット直下であること（取り込み済み判定に METADATA$FILENAME を使うため）
        dry_run: True の場合、SQL を生成するが実行しない（生成した SQL は戻り値の "sql" に入る）
    """

    stage: str = "KAFKA_DB.KAFKA_SCHEMA.COMMON_STAGE"
    dry_run: bool = False


class LandingLoadError(RuntimeError):
    """取り込みの途中で失敗した。失敗するまでに取り込んだファイルを files_loaded に持つ"""

    def __init__(self, message: str, files_loaded: Optional[list[str]] = None) -> None:
        super().__init__(message)
        self.files_loaded = files_loaded or []


class LandingLoad:
    """S3 (flat 形式) から Landing テーブルへのデータ取り込み

    Camel を CDC_OUTPUT_FORMAT=flat で起動して出力したファイルを、
    COPY INTO + Schema Evolution で Landing テーブルへ取り込む。

    使い方（Compaction の Compactor と同じく、テーブルごとに run を呼ぶ）:

        loader = LandingLoad(LandingLoadOptions(stage="DB.SCHEMA.STAGE"), snowflake_config)
        loader.load_ddl(s3_prefix="sqlserver-cdc-DDL", ddl_table="DB.SCHEMA.DDL_TABLE")
        loader.run(s3_prefix="sqlserver-cdc-testDB.dbo.Users", landing_table="DB.SCHEMA.STG_USERS")

    run / load_ddl はそれぞれ呼び出しの中で Snowflake に接続し、終わったら閉じる。
    """

    def __init__(self, options: LandingLoadOptions, snowflake_config: SnowflakeConfig) -> None:
        self.options = options

        settings_kwargs: dict[str, Any] = {
            "SNOWFLAKE_ACCOUNT": snowflake_config.account,
            "SNOWFLAKE_USER": snowflake_config.user,
            "SNOWFLAKE_WAREHOUSE": snowflake_config.warehouse,
        }
        if snowflake_config.password:
            settings_kwargs["SNOWFLAKE_PASSWORD"] = snowflake_config.password
        if snowflake_config.private_key_path:
            settings_kwargs["SNOWFLAKE_PRIVATE_KEY_PATH"] = snowflake_config.private_key_path
        elif snowflake_config.private_key:
            settings_kwargs["SNOWFLAKE_PRIVATE_KEY"] = snowflake_config.private_key
        if snowflake_config.private_key_passphrase:
            settings_kwargs["SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"] = (
                snowflake_config.private_key_passphrase
            )
        if snowflake_config.role:
            settings_kwargs["SNOWFLAKE_ROLE"] = snowflake_config.role

        self.client = SnowflakeClient(Settings(**settings_kwargs))

    # ------------------------------------------------------------------
    # 公開 API
    # ------------------------------------------------------------------

    def run(self, *, s3_prefix: str, landing_table: str) -> dict[str, Any]:
        """1 テーブル分の DML ファイルを Landing テーブルへ取り込む

        1. Landing テーブルを作成（無ければ。メタカラムのみ、業務カラムは Schema Evolution で追加）
        2. s3_prefix 配下の未取り込みファイルを、古い順に 1 つずつ COPY INTO

        Args:
            s3_prefix: そのテーブルの DML ファイルが置かれたステージ上のフォルダ。
                Camel の出力先 "<topic-prefix>-<db>.<schema>.<table>"（例: sqlserver-cdc-testDB.dbo.Users）
            landing_table: 取り込み先の Landing テーブル（database.schema.table）

        Returns:
            dict:
                - landing_table / s3_prefix: 引数の値
                - files_listed: ステージ上のファイル数
                - files_pending: 未取り込みだったファイル数
                - files_loaded: 今回取り込んだファイル（古い順）
                - rows_loaded: 今回取り込んだ行数
                - sql: dry_run の場合のみ。実行する SQL

        Raises:
            LandingLoadError: COPY INTO が失敗した。そのファイルで止まり、以降のファイルは取り込まない
                （次回の実行で失敗したファイルから再開する）
        """
        _require(s3_prefix=s3_prefix, landing_table=landing_table)
        s3_prefix = s3_prefix.strip("/")

        if self.options.dry_run:
            return {
                "landing_table": landing_table,
                "s3_prefix": s3_prefix,
                "files_listed": 0,
                "files_pending": 0,
                "files_loaded": [],
                "rows_loaded": 0,
                "sql": [
                    self._create_landing_table_sql(landing_table),
                    self._list_sql(s3_prefix),
                    self._loaded_files_sql(landing_table),
                    self._copy_file_sql(landing_table, "<未取り込みのファイルごと>"),
                ],
            }

        self.client.connect()
        try:
            self.client.execute_query(self._create_landing_table_sql(landing_table))
            copy_result = self._copy_into_landing_table(landing_table, s3_prefix)
        finally:
            self.client.close()

        return {"landing_table": landing_table, "s3_prefix": s3_prefix, **copy_result}

    def load_ddl(self, *, s3_prefix: str, ddl_table: str) -> dict[str, Any]:
        """DDL イベントを DDL テーブルへ取り込む

        DDL テーブルの列構成は Compaction が読む形に合わせてあるので、ddl_table を
        そのまま Compactor.run(ddl_table=...) に渡せる。DDL イベントはコネクタ単位で
        1 か所に出力されるため、テーブルごとではなく Compaction の前に 1 回呼べばよい。

        Args:
            s3_prefix: DDL イベントのファイルが置かれたステージ上のフォルダ（例: sqlserver-cdc-DDL）
            ddl_table: 取り込み先の DDL テーブル（database.schema.table）

        Returns:
            dict:
                - ddl_table / s3_prefix: 引数の値
                - files_loaded: 今回取り込んだファイル
                - rows_loaded: 今回取り込んだ行数
                - sql: dry_run の場合のみ。実行する SQL
        """
        _require(s3_prefix=s3_prefix, ddl_table=ddl_table)
        s3_prefix = s3_prefix.strip("/")
        create_sql = self._create_ddl_table_sql(ddl_table)
        copy_sql = self._copy_ddl_sql(ddl_table, s3_prefix)

        if self.options.dry_run:
            return {
                "ddl_table": ddl_table,
                "s3_prefix": s3_prefix,
                "files_loaded": [],
                "rows_loaded": 0,
                "sql": [create_sql, copy_sql],
            }

        self.client.connect()
        try:
            self.client.execute_query(create_sql)
            rows = self.client.execute_query(copy_sql)
        except ProgrammingError as e:
            raise LandingLoadError(f"DDL イベント取り込みエラー ({ddl_table}): {e}") from e
        finally:
            self.client.close()

        loaded = [r for r in rows if r.get("status") in ("LOADED", "PARTIALLY_LOADED")]
        return {
            "ddl_table": ddl_table,
            "s3_prefix": s3_prefix,
            "files_loaded": [self._to_rel_path(r["file"]) for r in loaded],
            "rows_loaded": sum(int(r.get("rows_loaded") or 0) for r in loaded),
        }

    # ------------------------------------------------------------------
    # Landing テーブル
    # ------------------------------------------------------------------

    @property
    def _stage(self) -> str:
        return f"@{self.options.stage.lstrip('@')}"

    @staticmethod
    def _create_landing_table_sql(landing_table: str) -> str:
        """メタカラムだけの Landing テーブル。業務カラムは Schema Evolution で自動追加される"""
        return f"""
        CREATE TABLE IF NOT EXISTS {landing_table} (
            RECORD_METADATA            VARIANT,
            __OP                       VARCHAR,
            __DELETED                  VARCHAR,
            __SOURCE_TS_MS             NUMBER(38,0),
            __TRANSACTION_ID           VARCHAR,
            __TRANSACTION_TOTAL_ORDER  NUMBER(38,0),
            __SOURCE_COMMIT_LSN        VARCHAR,
            __CDC_SYNCED               TIMESTAMP_NTZ,
            __SOURCE_FILE              VARCHAR,
            __SOURCE_ROW_NUMBER        NUMBER(38,0)
        )
        ENABLE_SCHEMA_EVOLUTION = TRUE;
        """

    def _list_sql(self, s3_prefix: str) -> str:
        return f"LIST {self._stage}/{s3_prefix}/ PATTERN = '{FILE_PATTERN}'"

    @staticmethod
    def _loaded_files_sql(landing_table: str) -> str:
        return (
            f"SELECT DISTINCT __SOURCE_FILE AS F FROM {landing_table} "
            "WHERE __SOURCE_FILE IS NOT NULL"
        )

    def _copy_file_sql(self, landing_table: str, rel_path: str) -> str:
        escaped = rel_path.replace("'", "''")
        return f"""
        COPY INTO {landing_table}
        FROM {self._stage}
        FILES = ('{escaped}')
        FILE_FORMAT = (TYPE = JSON COMPRESSION = AUTO)
        MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
        INCLUDE_METADATA = (
            __CDC_SYNCED = METADATA$START_SCAN_TIME,
            __SOURCE_FILE = METADATA$FILENAME,
            __SOURCE_ROW_NUMBER = METADATA$FILE_ROW_NUMBER
        )
        """

    @staticmethod
    def _to_rel_path(name: str) -> str:
        """LIST の name（'s3://<bucket>/<相対パス>'）をステージからの相対パスにする"""
        return re.sub(r"^s3://[^/]+/", "", name)

    def _copy_into_landing_table(self, landing_table: str, s3_prefix: str) -> dict[str, Any]:
        """未取り込みのファイルを古い順に 1 つずつ COPY INTO する

        Schema Evolution は最初にその列を持ってきたファイルの値で型を決めるため、
        変更順どおりに取り込む。1 ファイルでも失敗したらそこで止める。
        """
        try:
            listed = self.client.execute_query(self._list_sql(s3_prefix))
            staged = {self._to_rel_path(r["name"]) for r in listed}
            loaded = {r["F"] for r in self.client.execute_query(self._loaded_files_sql(landing_table))}
        except ProgrammingError as e:
            raise LandingLoadError(f"ファイル一覧取得エラー ({landing_table}): {e}") from e

        # dt=yyyyMMdd/yyyyMMddHHmmssSSS-... なので文字列順 = 出力時刻順
        pending = sorted(staged - loaded)
        logger.info("%s: ステージ上 %d ファイル, 未取り込み %d", landing_table, len(staged), len(pending))

        files_loaded: list[str] = []
        rows_loaded = 0
        for rel_path in pending:
            try:
                rows = self.client.execute_query(self._copy_file_sql(landing_table, rel_path))
            except ProgrammingError as e:
                raise LandingLoadError(
                    f"COPY INTO エラー ({landing_table}, file={rel_path}, "
                    f"取り込み済み {len(files_loaded)}/{len(pending)}): {e}",
                    files_loaded=files_loaded,
                ) from e
            files_loaded.append(rel_path)
            rows_loaded += sum(int(r.get("rows_loaded") or 0) for r in rows)

        return {
            "files_listed": len(staged),
            "files_pending": len(pending),
            "files_loaded": files_loaded,
            "rows_loaded": rows_loaded,
        }

    # ------------------------------------------------------------------
    # DDL テーブル
    # ------------------------------------------------------------------

    @staticmethod
    def _create_ddl_table_sql(ddl_table: str) -> str:
        # 列構成は Compaction が読む DDL テーブル（Snowflake Kafka Connector が作る形）に合わせる。
        # Compaction は DDL / TS_MS / TABLECHANGES / DATABASENAME を参照する。
        # __ で始まる列は landing_load 独自の補助列（取り込み元ファイルなど）。
        return f"""
        CREATE TABLE IF NOT EXISTS {ddl_table} (
            RECORD_METADATA      VARIANT,
            TABLECHANGES         ARRAY,
            SOURCE               VARIANT,
            DATABASENAME         VARCHAR,
            TS_MS                NUMBER(38,0),
            DDL                  VARCHAR,
            SCHEMANAME           VARCHAR,
            __SOURCE_COMMIT_LSN  VARCHAR,
            __CDC_SYNCED         TIMESTAMP_NTZ,
            __SOURCE_FILE        VARCHAR,
            __SOURCE_ROW_NUMBER  NUMBER(38,0)
        );
        """

    def _copy_ddl_sql(self, ddl_table: str, s3_prefix: str) -> str:
        # 列構成が固定で型が取り込み順に左右されないため、1 ファイルずつではなく一括で COPY する。
        # 取り込み済みファイルはロード履歴（64 日保持）でスキップされる。
        return f"""
        COPY INTO {ddl_table} (
            RECORD_METADATA, TABLECHANGES, SOURCE, DATABASENAME, TS_MS, DDL, SCHEMANAME,
            __SOURCE_COMMIT_LSN, __CDC_SYNCED, __SOURCE_FILE, __SOURCE_ROW_NUMBER
        )
        FROM (
            SELECT
                OBJECT_CONSTRUCT_KEEP_NULL('transaction', $1:transaction),
                $1:tableChanges,
                $1:source,
                $1:source:db::VARCHAR,
                $1:source:ts_ms::NUMBER,
                $1:ddl::VARCHAR,
                $1:source:schema::VARCHAR,
                $1:source:commit_lsn::VARCHAR,
                METADATA$START_SCAN_TIME,
                METADATA$FILENAME,
                METADATA$FILE_ROW_NUMBER
            FROM {self._stage}/{s3_prefix}/
        )
        PATTERN = '{FILE_PATTERN}'
        FILE_FORMAT = (TYPE = JSON COMPRESSION = AUTO);
        """


def _require(**kwargs: Optional[str]) -> None:
    missing = [k for k, v in kwargs.items() if not v]
    if missing:
        raise ValueError(f"{', '.join(missing)} を指定してください")
