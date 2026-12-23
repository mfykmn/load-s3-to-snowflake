# copy_into

S3 上の Debezium JSON ファイルを Snowflake RAW テーブルへ COPY INTO するスクリプト。

## 役割

```
S3 (Debezium JSON)  →  [copy_into]  →  RAW テーブル (VARIANT)
```

- S3 External Stage を作成し COPY INTO を実行
- RAW テーブルが未存在の場合は自動作成
- `PAYLOAD`（VARIANT）・`SOURCE_FILE`・`SOURCE_ROW_NUMBER`・`LOADED_AT` の4カラム構成で格納

## セットアップ

```bash
cd src/copy_into
python -m venv venv
source venv/bin/activate
pip install -e ".[dev]"
cp .env.example .env
```

`.env` を環境に合わせて編集してください。

## 実行

SQL だけ確認（dry-run）:

```bash
python copy_into.py --dry-run
```

実際にロード:

```bash
python copy_into.py
```

フル再取り込み:

```bash
python copy_into.py --truncate-before-load
```

## RAW テーブルの構造

```sql
CREATE TABLE KAFKA_DB.KAFKA_SCHEMA.RAW_TABLE (
    PAYLOAD           VARIANT,
    SOURCE_FILE       VARCHAR,
    SOURCE_ROW_NUMBER NUMBER,
    LOADED_AT         TIMESTAMP_NTZ
);
```
