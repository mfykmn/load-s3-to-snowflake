# LandingLoad Python ライブラリとしての利用方法

## 1. インストール方法

whl ファイルをプロジェクトの vendor ディレクトリ等にコピーし、requirements.txt でパスを指定してインストールしてください。

```txt
./vendor/landing_load-0.1.0-py3-none-any.whl
```

またはローカルで直接インストール:

```bash
pip install -e ./src/landing_load
```

## 2. Python コードからの利用例

```python
from landing_load import LandingLoad, LandingLoadError, LandingLoadOptions, SnowflakeConfig

options = LandingLoadOptions(
    stage="KAFKA_DB.KAFKA_SCHEMA.COMMON_STAGE",  # S3 を指す外部ステージ
    dry_run=False,
)

snowflake_config = SnowflakeConfig(
    account="your_account",
    user="your_user",
    private_key_path="./rsa_key.pem",          # または private_key="..."（PEM）/ password="..."
    private_key_passphrase="your_passphrase",  # 任意
    warehouse="COMPUTE_WH",
    role="your_role",  # 任意
)

loader = LandingLoad(options, snowflake_config)

# DDL イベント → DDL テーブル（コネクタ単位で 1 回）
ddl_result = loader.load_ddl(
    s3_prefix="sqlserver-cdc-DDL",
    ddl_table="KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_DDL",
)

# DML → Landing テーブル（テーブルごと）
result = loader.run(
    s3_prefix="sqlserver-cdc-testDB.dbo.Users",
    landing_table="KAFKA_DB.KAFKA_SCHEMA.STG_USERS",
)
print(result)
```

`run()` / `load_ddl()` は呼び出しの中で Snowflake に接続し、終わったら閉じます（`Compactor.run()` と同じ）。

### 戻り値

`run()`:

```python
{
    "landing_table": "KAFKA_DB.KAFKA_SCHEMA.STG_USERS",
    "s3_prefix": "sqlserver-cdc-testDB.dbo.Users",
    "files_listed": 120,     # ステージ上のファイル数
    "files_pending": 3,      # 未取り込みだったファイル数
    "files_loaded": [...],   # 今回取り込んだファイル（古い順）
    "rows_loaded": 15000,    # 今回取り込んだ行数
}
```

`load_ddl()`:

```python
{
    "ddl_table": "KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_DDL",
    "s3_prefix": "sqlserver-cdc-DDL",
    "files_loaded": [...],   # 今回取り込んだファイル
    "rows_loaded": 2,
}
```

`dry_run=True` の場合は Snowflake に接続せず、実行する SQL を `"sql"` に入れて返します。

### エラー

`run()` は COPY INTO が失敗したファイルで止まり、`LandingLoadError` を送出します。
`files_loaded` にそれまでに取り込んだファイルが入ります。次回の `run()` は失敗したファイルから再開します。

```python
try:
    loader.run(s3_prefix=..., landing_table=...)
except LandingLoadError as e:
    print(e)               # どのテーブルのどのファイルで止まったか
    print(e.files_loaded)  # 止まるまでに取り込んだファイル
```

## 3. Compaction と続けて実行する例

`load_ddl()` に渡した `ddl_table` と `run()` に渡した `landing_table` を、そのまま `Compactor.run()` に渡します。

```python
from compactor import Compactor, CompactorOptions
from compactor import SnowflakeConfig as CompactorSnowflakeConfig
from landing_load import LandingLoad, LandingLoadOptions, SnowflakeConfig

DDL_TABLE = "KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_DDL"
TABLES = [
    # (s3_prefix, landing_table, target_table, source_database, source_schema, source_table_name)
    (
        "sqlserver-cdc-testDB.dbo.Users",
        "KAFKA_DB.KAFKA_SCHEMA.STG_USERS",
        "KAFKA_DB.KAFKA_SCHEMA.USERS",
        "testDB", "dbo", "Users",
    ),
]

loader = LandingLoad(LandingLoadOptions(stage="KAFKA_DB.KAFKA_SCHEMA.COMMON_STAGE"), SnowflakeConfig(...))
compactor = Compactor(
    CompactorOptions(
        source_type="sqlserver",
        deleted_flag_column="__DELETED",               # LandingLoad が作る削除フラグ列
        inter_tx_order_column="__SOURCE_COMMIT_LSN",
        intra_tx_order_column="__TRANSACTION_TOTAL_ORDER",
    ),
    CompactorSnowflakeConfig(...),  # Compaction の SnowflakeConfig は private_key（PEM 文字列）で指定
)

loader.load_ddl(s3_prefix="sqlserver-cdc-DDL", ddl_table=DDL_TABLE)
for s3_prefix, landing, target, db, schema, table in TABLES:
    loader.run(s3_prefix=s3_prefix, landing_table=landing)
    compactor.run(
        ddl_table=DDL_TABLE,
        landing_table=landing,
        target_table=target,
        source_database=db,
        source_schema=schema,
        source_table_name=table,
    )
```

## 4. whl ファイルのビルド方法

```bash
cd src/landing_load
pip install hatchling
python -m hatchling build
# dist/landing_load-0.1.0-py3-none-any.whl が生成される
```
