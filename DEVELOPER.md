# DEVELOPER - SchemaEvolution を DWH の機能で行うパターンの実行手順

ソース DB（SQL Server）の変更を、camel-debezium-to-s3 → S3 → LandingLoad → Compaction の順に流して Target テーブルまで反映するための、ローカルでのコマンド実行手順です。

## 全体像

```text
SQL Server
  → [camel-debezium-to-s3 (CDC_OUTPUT_FORMAT=flat)]  → S3
        ├ <topic-prefix>-<db>.<schema>.<table>/  (DML)
        └ <topic-prefix>-DDL/                    (DDL)
  → [LandingLoad load_ddl]  → DDL テーブル      ─┐
  → [LandingLoad run]       → Landing テーブル  ─┴→ [Compaction] → Target テーブル
```

| ツール | リポジトリ | 動かし方 | やること |
|--------|-----------|---------|---------|
| `camel-debezium-to-s3` | `camel-debezium-to-s3` | **常駐**（事前に起動しておく） | Debezium で変更を取得し、flat 形式の JSON で S3 に出力し続ける |
| LandingLoad | このリポジトリ `src/landing_load` | **バッチ**（繰り返し実行） | S3 → DDL テーブル / Landing テーブルへ COPY INTO（Schema Evolution で列を自動追加） |
| Compaction | `pj-jupiter/Compaction` | **バッチ**（繰り返し実行） | Landing → Target へ MERGE（DDL テーブルからスキーマを読み、型を変換） |

> `src/copy_into`（S3 → RAW テーブル）と `src/landing_sync`（RAW → Landing）は「SchemaEvolution を自前で実装するパターン」用で、このパターンでは使いません。
> このパターンでは LandingLoad が COPY INTO を実行します。

## CDCプロセスの実行(常時稼働)

事前準備が済んだら camel-debezium-to-s3 を起動し、起動したままにしておきます。

```bash
AWS_PROFILE=cdc-assume QUARKUS_PROFILE=sqlserver-aws CDC_OUTPUT_FORMAT=flat java -jar build/quarkus-app/quarkus-run.jar
```

- 初回起動時はスナップショット（既存行、`__OP=r`）が出力され、以降は変更（`c` / `u` / `d`）を出力し続けます。
- 停止して再起動した場合は、前回の続き（offset）から出力します。
- ファイルはテーブルごとに **10,000 件または 60 秒** でまとめて出力されます。

S3を確認して `dt=yyyyMMdd/yyyyMMddHHmmssSSS-....jsonl.gz` のファイルが出ていれば準備完了です。

## ETL処理実行（バッチ実行）

camel-debezium-to-s3 が起動している状態で、Step 1 → Step 2 を実行します。
ソース DB に変更を加えた後に流す場合は、SQL Server で INSERT / UPDATE / DELETE / ALTER TABLE を実行し、
camel-debezium-to-s3 がファイルを出力するまで 60 秒ほど待ってから Step 1 を実行してください。

### Step 1. LandingLoad で Snowflake に取り込む（ターミナル B）

```bash
cd src/landing_load
cp .env.example .env

export DDL_PREFIX=sqlserver-cdc-DDL
export LANDING_PREFIX=sqlserver-cdc-testDB.cdc_streaming_test.SCHEMA_CHANGE_ALTER
export DDL_TABLE=KAFKA_DB.KAFKA_SCHEMA.STG_LANDING_SYNC_DDL
export LANDING_TABLE=KAFKA_DB.KAFKA_SCHEMA.STG_LANDING_SYNC_DEMO

# まず dry-run で SQL を確認（Snowflake には接続しない）
python main.py \
  --ddl-s3-prefix $DDL_PREFIX \
  --ddl-table $DDL_TABLE \
  --landing-s3-prefix $LANDING_PREFIX \
  --landing-table $LANDING_TABLE \
  --dry-run

# 実行（DDL → Landing の順に取り込む）
python main.py \
  --ddl-s3-prefix $DDL_PREFIX \
  --ddl-table $DDL_TABLE \
  --landing-s3-prefix $LANDING_PREFIX \
  --landing-table $LANDING_TABLE \
  --verbose
```

- 結果は JSON で出力されます。`landing.files_loaded` が今回取り込んだファイル、`rows_loaded` が行数です。
- 取り込み済みのファイルはスキップされるので、何度実行しても重複しません。
- 失敗した場合は終了コード 1 で、`error` にどのファイルで止まったかが出ます（次回はそのファイルから再開）。

### Step 2. Compaction で Target に反映する（ターミナル B）

```bash
cd $COMPACTION_DIR

export DDL_TABLE=KAFKA_DB.KAFKA_SCHEMA.STG_LANDING_SYNC_DDL
export LANDING_TABLE=KAFKA_DB.KAFKA_SCHEMA.STG_LANDING_SYNC_DEMO
export TARGET_TABLE=KAFKA_DB.KAFKA_SCHEMA.TARGET_SYNC_DEMO
export SRC_DB=testDB
export SRC_SCHEMA=cdc_streaming_test
export SRC_TABLE=SCHEMA_CHANGE_ALTER

# まず dry-run で MERGE 文を確認
make run ARGS="--source-type sqlserver \
  --ddl-table $DDL_TABLE \
  --landing-table $LANDING_TABLE \
  --target-table $TARGET_TABLE \
  --source-database $SRC_DB \
  --source-schema $SRC_SCHEMA \
  --source-table-name $SRC_TABLE \
  --inter-tx-order-column __SOURCE_COMMIT_LSN \
  --intra-tx-order-column __TRANSACTION_TOTAL_ORDER \
  --dry-run --verbose"

# 実行（--dry-run を外す）
make run ARGS="--source-type sqlserver \
  --ddl-table $DDL_TABLE \
  --landing-table $LANDING_TABLE \
  --target-table $TARGET_TABLE \
  --source-database $SRC_DB \
  --source-schema $SRC_SCHEMA \
  --source-table-name $SRC_TABLE \
  --inter-tx-order-column __SOURCE_COMMIT_LSN \
  --intra-tx-order-column __TRANSACTION_TOTAL_ORDER \
  --verbose"
```
