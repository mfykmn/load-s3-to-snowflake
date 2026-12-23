from __future__ import annotations

import argparse
import os
import re
from dataclasses import dataclass
from typing import List

from dotenv import load_dotenv
import snowflake.connector


IDENTIFIER_RE = re.compile(r"^[A-Za-z_][A-Za-z0-9_$]*$")


class ConfigError(ValueError):
    """Raised when required configuration is missing or invalid."""


@dataclass
class Config:
    account: str
    user: str
    password: str | None
    private_key_path: str | None
    private_key_passphrase: str | None
    role: str | None
    warehouse: str
    database: str
    schema: str
    login_timeout: int
    network_timeout: int
    s3_uri: str
    stage_name: str
    file_format_name: str
    landing_table: str
    s3_file_pattern: str
    on_error: str
    force: bool
    storage_integration: str | None
    aws_key_id: str | None
    aws_secret_key: str | None
    aws_session_token: str | None


def read_required_env(name: str) -> str:
    value = os.getenv(name, "").strip()
    if not value:
        raise ConfigError(f"Environment variable is required: {name}")
    return value


def read_bool_env(name: str, default: bool) -> bool:
    raw = os.getenv(name)
    if raw is None:
        return default
    val = raw.strip().lower()
    if val in {"1", "true", "yes", "on"}:
        return True
    if val in {"0", "false", "no", "off"}:
        return False
    raise ConfigError(f"Invalid boolean value for {name}: {raw}")


def read_int_env(name: str, default: int) -> int:
    raw = os.getenv(name)
    if raw is None or not raw.strip():
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigError(f"Invalid integer value for {name}: {raw}") from exc
    if value <= 0:
        raise ConfigError(f"{name} must be positive: {raw}")
    return value


def validate_identifier(name: str, value: str) -> str:
    if not IDENTIFIER_RE.match(value):
        raise ConfigError(
            f"{name} must match {IDENTIFIER_RE.pattern}. actual={value!r}"
        )
    return value.upper()


def quote_ident(name: str) -> str:
    return f'"{name}"'


def quote_literal(value: str) -> str:
    return "'" + value.replace("'", "''") + "'"


def load_config() -> Config:
    load_dotenv()

    password = os.getenv("SNOWFLAKE_PASSWORD", "").strip() or None
    private_key_path = os.getenv("SNOWFLAKE_PRIVATE_KEY_PATH", "").strip() or None
    private_key_passphrase = (
        os.getenv("SNOWFLAKE_PRIVATE_KEY_PASSPHRASE", "").strip() or None
    )

    if not password and not private_key_path:
        raise ConfigError(
            "Set either SNOWFLAKE_PASSWORD or SNOWFLAKE_PRIVATE_KEY_PATH"
        )

    return Config(
        account=read_required_env("SNOWFLAKE_ACCOUNT"),
        user=read_required_env("SNOWFLAKE_USER"),
        password=password,
        private_key_path=private_key_path,
        private_key_passphrase=private_key_passphrase,
        role=os.getenv("SNOWFLAKE_ROLE", "").strip() or None,
        warehouse=validate_identifier(
            "SNOWFLAKE_WAREHOUSE", read_required_env("SNOWFLAKE_WAREHOUSE")
        ),
        database=validate_identifier(
            "SNOWFLAKE_DATABASE", read_required_env("SNOWFLAKE_DATABASE")
        ),
        schema=validate_identifier(
            "SNOWFLAKE_SCHEMA", read_required_env("SNOWFLAKE_SCHEMA")
        ),
        login_timeout=read_int_env("SNOWFLAKE_LOGIN_TIMEOUT", 60),
        network_timeout=read_int_env("SNOWFLAKE_NETWORK_TIMEOUT", 300),
        s3_uri=read_required_env("S3_URI"),
        stage_name=validate_identifier("STAGE_NAME", os.getenv("STAGE_NAME", "S3_LANDING_STAGE")),
        file_format_name=validate_identifier(
            "FILE_FORMAT_NAME", os.getenv("FILE_FORMAT_NAME", "JSON_LANDING_FF")
        ),
        landing_table=validate_identifier(
            "LANDING_TABLE", os.getenv("LANDING_TABLE", "LANDING_RAW")
        ),
        s3_file_pattern=os.getenv("S3_FILE_PATTERN", r".*\\.json(\\.gz)?").strip(),
        on_error=os.getenv("ON_ERROR", "CONTINUE").strip(),
        force=read_bool_env("FORCE", default=False),
        storage_integration=os.getenv("SNOWFLAKE_STORAGE_INTEGRATION", "").strip() or None,
        aws_key_id=os.getenv("AWS_KEY_ID", "").strip() or None,
        aws_secret_key=os.getenv("AWS_SECRET_KEY", "").strip() or None,
        aws_session_token=os.getenv("AWS_SESSION_TOKEN", "").strip() or None,
    )


def fq_name(database: str, schema: str, object_name: str) -> str:
    return ".".join([quote_ident(database), quote_ident(schema), quote_ident(object_name)])


def stage_credentials_sql(cfg: Config) -> str:
    if cfg.storage_integration:
        integration = validate_identifier(
            "SNOWFLAKE_STORAGE_INTEGRATION", cfg.storage_integration
        )
        return f"STORAGE_INTEGRATION = {quote_ident(integration)}"

    if not cfg.aws_key_id or not cfg.aws_secret_key:
        raise ConfigError(
            "Set SNOWFLAKE_STORAGE_INTEGRATION or both AWS_KEY_ID and AWS_SECRET_KEY"
        )

    parts = [
        f"AWS_KEY_ID = {quote_literal(cfg.aws_key_id)}",
        f"AWS_SECRET_KEY = {quote_literal(cfg.aws_secret_key)}",
    ]
    if cfg.aws_session_token:
        parts.append(f"AWS_TOKEN = {quote_literal(cfg.aws_session_token)}")

    return "CREDENTIALS = (" + " ".join(parts) + ")"


def build_sql(cfg: Config, truncate_before_load: bool) -> List[str]:
    stage = fq_name(cfg.database, cfg.schema, cfg.stage_name)
    file_format = fq_name(cfg.database, cfg.schema, cfg.file_format_name)
    landing_table = fq_name(cfg.database, cfg.schema, cfg.landing_table)

    stmts = [
        f"CREATE SCHEMA IF NOT EXISTS {quote_ident(cfg.database)}.{quote_ident(cfg.schema)}",
        f"CREATE FILE FORMAT IF NOT EXISTS {file_format} TYPE = JSON STRIP_OUTER_ARRAY = TRUE COMPRESSION = AUTO",
        (
            f"CREATE STAGE IF NOT EXISTS {stage} "
            f"URL = {quote_literal(cfg.s3_uri)} "
            f"{stage_credentials_sql(cfg)} "
            f"FILE_FORMAT = (FORMAT_NAME = {file_format})"
        ),
        (
            f"CREATE TABLE IF NOT EXISTS {landing_table} ("
            "payload VARIANT, "
            "source_file STRING, "
            "source_row_number NUMBER, "
            "loaded_at TIMESTAMP_NTZ"
            ")"
        ),
    ]

    if truncate_before_load:
        stmts.append(f"TRUNCATE TABLE {landing_table}")

    force_literal = "TRUE" if cfg.force else "FALSE"
    stmts.append(
        (
            f"COPY INTO {landing_table} "
            "(payload, source_file, source_row_number, loaded_at) "
            "FROM ("
            "SELECT $1, METADATA$FILENAME, METADATA$FILE_ROW_NUMBER, CURRENT_TIMESTAMP() "
            f"FROM @{stage}"
            ") "
            f"PATTERN = {quote_literal(cfg.s3_file_pattern)} "
            f"ON_ERROR = {quote_literal(cfg.on_error)} "
            f"FORCE = {force_literal}"
        )
    )

    return stmts


def build_connection_params(cfg: Config) -> dict[str, str | int | None]:
    params: dict[str, str | int | None] = {
        "account": cfg.account,
        "user": cfg.user,
        "role": cfg.role,
        "warehouse": cfg.warehouse,
        "database": cfg.database,
        "schema": cfg.schema,
        "login_timeout": cfg.login_timeout,
        "network_timeout": cfg.network_timeout,
    }

    if cfg.private_key_path:
        params["private_key_file"] = cfg.private_key_path
        if cfg.private_key_passphrase:
            params["private_key_file_pwd"] = cfg.private_key_passphrase
    else:
        params["password"] = cfg.password

    return params


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description="Load JSON files from S3 into Snowflake landing table."
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print SQL statements and exit without executing.",
    )
    parser.add_argument(
        "--truncate-before-load",
        action="store_true",
        help="Truncate landing table before COPY INTO.",
    )
    return parser.parse_args()


def main() -> None:
    args = parse_args()
    cfg = load_config()
    statements = build_sql(cfg, truncate_before_load=args.truncate_before_load)

    if args.dry_run:
        print("-- dry-run mode")
        for stmt in statements:
            print(stmt + ";")
        return

    conn = snowflake.connector.connect(**build_connection_params(cfg))

    try:
        with conn.cursor() as cur:
            for stmt in statements:
                print(f"Executing: {stmt}")
                cur.execute(stmt)
                if stmt.startswith("COPY INTO"):
                    result = cur.fetchall()
                    print("COPY INTO result rows:")
                    for row in result:
                        print(row)
    finally:
        conn.close()


if __name__ == "__main__":
    main()
