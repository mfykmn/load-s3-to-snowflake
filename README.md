# load-s3-to-snowflake

Debezium CDC データを S3 経由で Snowflake に取り込むパイプラインです。

## パイプライン概要

### SchemaEvolutionを自前で実装するパターン

```text
S3 (Debezium JSON)
  → [COPY INTO]    → RAW テーブル    (VARIANT)
  → [LandingSync]  → Landing テーブル (型付きカラム)
  → [Compaction]   → Target テーブル  (整形済み)
```

- **COPY INTO** (`src/copy_into/`): S3 → RAW テーブルへのデータ転送
- **LandingSync** (`src/landing_sync/`): RAW テーブル → Landing テーブルへのスキーマ同期・データ同期
SchemaEvolutionは自前実装
- **Compaction**: Landing → Target テーブルへの整形・MERGE（別リポジトリ）

### SchemaEvolutionをDWHの機能で行うパターン

```text
S3 (Debezium JSON(flat format))
  → [LandingLoad]  → Landing テーブル (型付きカラム)
  → [Compaction]   → Target テーブル  (整形済み)
```

- **LandingLoad** (`src/landing_load/`): S3 → Landing テーブルへの直接取り込み（RAW テーブルを経由しない）
  SchemaEvolutionは DWH の機能（Snowflake: `ENABLE_SCHEMA_EVOLUTION` + `COPY INTO ... MATCH_BY_COLUMN_NAME`）を利用
  列の型は最初に取り込んだファイルの値から決まるため、ファイルを出力時刻順に 1 つずつ取り込む
  DDL イベントは DDL テーブルへ取り込み、スキーマ変更履歴として保持
- **Compaction**: Landing → Target テーブルへの整形・MERGE（別リポジトリ）

Camel から Compaction まで通して動かす手順は [DEVELOPER.md](DEVELOPER.md) を参照。

※ DWHごとに`DWHでのSchemaEvolutionに対応しているか?`と`Landingテーブルの作成部分の実装`を行う必要がある
