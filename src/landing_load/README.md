# LandingLoad - S3 から Snowflake Landing テーブルへのデータ取り込み

Camel を `CDC_OUTPUT_FORMAT=flat` で起動して出力したファイルを、`COPY INTO` + Schema Evolution で Snowflake Landing テーブルへ取り込むツール。

Compaction（`Compactor`）と同じ形で、CLI からもライブラリ（`LandingLoad`）からも呼び出せます。
ライブラリとしての使い方は [README_PYLIB.md](README_PYLIB.md) を参照してください。

## パイプライン上の位置

```text
S3 (flat 形式)
  → LandingLoad.load_ddl  → DDL テーブル      ─┐
  → LandingLoad.run       → Landing テーブル  ─┴→ Compactor.run → Target テーブル
```

DDL テーブルの列構成は Compaction が読む形に合わせているので、`load_ddl` に渡した `ddl_table` を
そのまま `Compactor.run(ddl_table=...)` に、`run` に渡した `landing_table` を `Compactor.run(landing_table=...)` に渡せます。

## CLI での実行

```bash
cd src/landing_load
cp .env.example .env   # Snowflake 接続情報を設定

python main.py \
  --ddl-s3-prefix sqlserver-cdc-DDL \
  --ddl-table KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_DDL \
  --landing-s3-prefix sqlserver-cdc-testDB.cdc_streaming_test.SCHEMA_CHANGE_ALTER \
  --landing-table KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_SCHEMA_CHANGE_ALTER
```

- 1 回の実行で 1 テーブルを取り込みます（Compaction の CLI と同じ）。複数テーブルはテーブルごとに実行してください。
- DDL（`--ddl-*`）とLanding（`--landing-s3-prefix` / `--landing-table`）は、どちらか片方だけでも実行できます。両方指定すると DDL を先に取り込みます。
- whl をインストールした場合は `python main.py` の代わりに `landing-load` コマンドで実行できます。
- `--dry-run` を付けると、Snowflake に接続せず SQL を表示します（接続情報も不要）。
- 失敗した場合は終了コード 1 で、どのファイルで止まったか（`error`）と、それまでに取り込んだファイル（`files_loaded_before_error`）を出力します。

### オプション

| オプション | 説明 |
|-----------|------|
| `--landing-s3-prefix` | テーブルの DML ファイルが置かれたステージ上のフォルダ。Camel は `<topic-prefix>-<db>.<schema>.<table>/dt=yyyyMMdd/...` に出力するので、その先頭部分を指定する（`aws s3 ls s3://<bucket>/` で確認できる） |
| `--landing-table` | 取り込み先の Landing テーブル（`database.schema.table`） |
| `--ddl-s3-prefix` | DDL イベントのファイルが置かれたステージ上のフォルダ（例: `sqlserver-cdc-DDL`） |
| `--ddl-table` | 取り込み先の DDL テーブル（`database.schema.table`） |
| `--stage` | S3 を指す外部ステージ（既定: `KAFKA_DB.KAFKA_SCHEMA.COMMON_STAGE`、環境変数 `SNOWFLAKE_STAGE`） |
| `--dry-run` | SQL を生成するが実行しない |
| `--verbose`, `-v` | 詳細ログを出力 |

Snowflake の接続情報は `--account` / `--user` / `--password` / `--private-key-path` などの引数か、
環境変数（`.env`）の `SNOWFLAKE_ACCOUNT` / `SNOWFLAKE_USER` / `SNOWFLAKE_PASSWORD` /
`SNOWFLAKE_PRIVATE_KEY_PATH` / `SNOWFLAKE_PRIVATE_KEY_PASSPHRASE` / `SNOWFLAKE_WAREHOUSE` / `SNOWFLAKE_ROLE` で指定します。

## 処理フロー

### `run`: Step 1. Landing テーブル作成

メタカラムを持つ Landing テーブルを作成します。
業務カラムは Schema Evolution で自動追加されます。

**メタカラム:**

| カラム名 | 型 | 説明 |
|----------|-----|------|
| `RECORD_METADATA` | VARIANT | Kafka メタデータ（topic, key, op, source など） |
| `__OP` | VARCHAR | CDC オペレーション (r/c/u/d) |
| `__DELETED` | VARCHAR | 削除フラグ `'true'` / `'false'`（Compaction の `deleted_flag_column`） |
| `__SOURCE_TS_MS` | NUMBER(38,0) | ソース DB での変更時刻 (epoch ms) |
| `__TRANSACTION_ID` | VARCHAR | トランザクション ID |
| `__TRANSACTION_TOTAL_ORDER` | NUMBER(38,0) | トランザクション内の順序 |
| `__SOURCE_COMMIT_LSN` | VARCHAR | コミット LSN（SQL Server）/ SCN（Oracle） |
| `__CDC_SYNCED` | TIMESTAMP_NTZ | Snowflake への取り込み時刻 |
| `__SOURCE_FILE` | VARCHAR | 取り込み元ファイル（ステージからの相対パス） |
| `__SOURCE_ROW_NUMBER` | NUMBER(38,0) | ファイル内の行番号 |

### `run`: Step 2. COPY INTO でデータ取り込み

**重要:** ファイルは古い順に **1 つずつ** 取り込みます（順序保証が必要なため）

- Camel はファイル名を `<yyyyMMddHHmmssSSS>-<exchangeId>.jsonl.gz` で出力
- ファイル順 = 出力時刻順（＝ ソース DB のコミット順）
- 取り込み済みファイルは `__SOURCE_FILE` を見て自動スキップ
- 重複は COPY INTO のロード履歴で自動スキップ（64 日保持）
- 失敗したファイルで止まり、以降のファイルは取り込まない（次回の実行でそのファイルから再開）

### `load_ddl`: DDL イベント取り込み

DDL イベント用テーブルへ S3 からの DDL 情報を取り込みます。
DDL イベントはコネクタ単位で 1 か所に出力されるため、テーブルごとではなく Compaction の前に 1 回実行すれば足ります。

列構成は Compaction が読む DDL テーブル（Snowflake Kafka Connector が作る形）に合わせています。
Compaction の `--ddl-table` にこのテーブルをそのまま指定できます。

| カラム名 | 型 | 値 |
|----------|-----|------|
| `RECORD_METADATA` | VARIANT | `{"transaction": ...}` |
| `TABLECHANGES` | ARRAY | `tableChanges`（Debezium が解析した変更後のテーブル定義） |
| `SOURCE` | VARIANT | `source` |
| `DATABASENAME` | VARCHAR | `source:db` |
| `TS_MS` | NUMBER(38,0) | `source:ts_ms` |
| `DDL` | VARCHAR | 実行された DDL 文（スナップショット時は空） |
| `SCHEMANAME` | VARCHAR | `source:schema` |
| `__SOURCE_COMMIT_LSN` / `__CDC_SYNCED` / `__SOURCE_FILE` / `__SOURCE_ROW_NUMBER` | - | 補助列 |

## 順序付けの考慮（重要）

Landing テーブルへ入る行の順序 ≠ ソース DB での変更順です。

**方針:** Landing は append-only の履歴として、入った順序は気にしない。
読み出し側（Compaction など）でソース DB の順序キーを使って最新値を決める。

**主キーごとの最新状態を取得する例（SQL Server の場合）:**

```sql
SELECT *
FROM KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_SCHEMA_CHANGE_ALTER
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY id
  ORDER BY
    __SOURCE_COMMIT_LSN DESC,
    RECORD_METADATA:source:change_lsn::VARCHAR DESC NULLS LAST,
    RECORD_METADATA:source:event_serial_no::NUMBER DESC NULLS LAST
) = 1;
```

**Oracle の場合の ORDER BY:**

```sql
ORDER BY
  TRY_TO_NUMBER(__SOURCE_COMMIT_SCN) DESC,
  __TRANSACTION_TOTAL_ORDER DESC NULLS LAST,
  TRY_TO_NUMBER(RECORD_METADATA:source:scn::VARCHAR) DESC NULLS LAST
```

## SQL 版

元の SQL スクリプトは [sql/landing-load.sql](sql/landing-load.sql) を参照してください。

## See Also

- [LandingSync](../landing_sync/README.md) - RAW テーブルからのスキーマ同期

