#!/usr/bin/env python3
from __future__ import annotations

import argparse
import json
import logging
import os
import sys
from pathlib import Path
from typing import Any, Optional

from dotenv import load_dotenv

if __package__ is None or __package__ == "":
    sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

from landing_load import (  # noqa: E402
    LandingLoad,
    LandingLoadError,
    LandingLoadOptions,
    SnowflakeConfig,
)


def _env(name: str, default: Optional[str] = None) -> Optional[str]:
    value = os.getenv(name)
    return default if value is None or value == "" else value


def _to_json_safe(value: object) -> object:
    if isinstance(value, dict):
        return {k: _to_json_safe(v) for k, v in value.items()}
    if isinstance(value, list):
        return [_to_json_safe(v) for v in value]
    if hasattr(value, "isoformat"):
        try:
            return value.isoformat()  # datetime/date/time
        except Exception:
            return str(value)
    return value


def parse_arguments(argv: Optional[list[str]] = None) -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="LandingLoad CLI - S3 (flat 形式) から Landing テーブルへの取り込み",
        formatter_class=argparse.RawDescriptionHelpFormatter,
        epilog="""
使用例:
    DDL イベントとテーブル 1 つを取り込む（この後に Compaction を実行する）:
        python src/landing_load/main.py \\
            --ddl-s3-prefix sqlserver-cdc-DDL \\
            --ddl-table KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_DDL \\
            --landing-s3-prefix sqlserver-cdc-testDB.dbo.Users \\
            --landing-table KAFKA_DB.KAFKA_SCHEMA.STG_USERS

    DDL イベントだけ / テーブルだけでも実行できる（片方の組を省略する）。
    Snowflake の接続情報は環境変数（.env）からも読む。
        """,
    )

    target = parser.add_argument_group("取り込み対象")
    target.add_argument("--landing-s3-prefix", help="Landing テーブルに取り込む DML ファイルが置かれたステージ上のフォルダ")
    target.add_argument("--landing-table", help="取り込み先の Landing テーブル（database.schema.table）")
    target.add_argument("--ddl-s3-prefix", help="DDL イベントのファイルが置かれたステージ上のフォルダ")
    target.add_argument("--ddl-table", help="取り込み先の DDL テーブル（database.schema.table）")
    target.add_argument(
        "--stage",
        default=_env("SNOWFLAKE_STAGE", "KAFKA_DB.KAFKA_SCHEMA.COMMON_STAGE"),
        help="S3 を指す外部ステージ（database.schema.stage）",
    )
    parser.add_argument("--dry-run", action="store_true", help="SQL を生成するが実行しない")
    parser.add_argument("--verbose", "-v", action="store_true", help="詳細ログを出力")

    sf = parser.add_argument_group("Snowflake 接続（環境変数でも指定可）")
    sf.add_argument("--account", default=_env("SNOWFLAKE_ACCOUNT"))
    sf.add_argument("--user", default=_env("SNOWFLAKE_USER"))
    sf.add_argument("--password", default=_env("SNOWFLAKE_PASSWORD"))
    sf.add_argument("--private-key", default=_env("SNOWFLAKE_PRIVATE_KEY"), help="秘密鍵 (PEM)")
    sf.add_argument("--private-key-path", default=_env("SNOWFLAKE_PRIVATE_KEY_PATH"))
    sf.add_argument("--private-key-passphrase", default=_env("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE"))
    sf.add_argument("--warehouse", default=_env("SNOWFLAKE_WAREHOUSE", "COMPUTE_WH"))
    sf.add_argument("--role", default=_env("SNOWFLAKE_ROLE"))

    args = parser.parse_args(argv)

    for a, b in (("landing_s3_prefix", "landing_table"), ("ddl_s3_prefix", "ddl_table")):
        if bool(getattr(args, a)) != bool(getattr(args, b)):
            parser.error(f"--{a.replace('_', '-')} と --{b.replace('_', '-')} は両方指定してください")
    if not args.landing_s3_prefix and not args.ddl_s3_prefix:
        parser.error("--landing-s3-prefix/--landing-table か --ddl-s3-prefix/--ddl-table を指定してください")
    if not args.dry_run:
        if not args.account or not args.user:
            parser.error("SNOWFLAKE_ACCOUNT / SNOWFLAKE_USER（または --account / --user）が必要です")
        if not (args.password or args.private_key or args.private_key_path):
            parser.error(
                "SNOWFLAKE_PASSWORD / SNOWFLAKE_PRIVATE_KEY / SNOWFLAKE_PRIVATE_KEY_PATH の"
                "いずれかが必要です"
            )
    return args


def main(argv: Optional[list[str]] = None) -> int:
    load_dotenv()
    args = parse_arguments(argv)
    logging.basicConfig(level=logging.INFO if args.verbose else logging.WARNING)

    loader = LandingLoad(
        LandingLoadOptions(stage=args.stage, dry_run=args.dry_run),
        SnowflakeConfig(
            account=args.account or "",
            user=args.user or "",
            password=args.password,
            private_key=None if args.private_key_path else args.private_key,
            private_key_path=args.private_key_path,
            private_key_passphrase=args.private_key_passphrase,
            warehouse=args.warehouse,
            role=args.role,
        ),
    )

    result: dict[str, Any] = {}
    try:
        # DDL を先に取り込む（Compaction は DDL テーブルからスキーマを読むため）
        if args.ddl_s3_prefix:
            result["ddl"] = loader.load_ddl(s3_prefix=args.ddl_s3_prefix, ddl_table=args.ddl_table)
        if args.landing_s3_prefix:
            result["landing"] = loader.run(s3_prefix=args.landing_s3_prefix, landing_table=args.landing_table)
    except LandingLoadError as e:
        result["error"] = str(e)
        result["files_loaded_before_error"] = e.files_loaded
        print(json.dumps(_to_json_safe(result), ensure_ascii=False, indent=2))
        return 1

    if args.dry_run:
        for part in result.values():
            for sql in part.pop("sql"):
                print(sql)
    print(json.dumps(_to_json_safe(result), ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
