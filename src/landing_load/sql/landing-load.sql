-- =============================================================================
-- ※ Python で実装する前に、Snowflake 上で手作業で流して動作を確かめるために作った SQL スクリプト
--
-- S3 (flat 形式) → Landing テーブルへの直接取り込み
--   Camel を CDC_OUTPUT_FORMAT=flat で起動して出力したファイルを、
--   COPY INTO + Schema Evolution で Landing テーブルへ取り込む。
--   （LandingSync を使う場合は RAW テーブル経由）
--   DDL イベント（スキーマ変更履歴）は 5. で DDL テーブルへ取り込む。
--
-- 前提: STORAGE INTEGRATION / COMMON_STAGE は s3-to-snowflake-init.sql で作成済み
-- =============================================================================

USE KAFKA_DB.KAFKA_SCHEMA;

-- -----------------------------------------------------------------------------
-- 1. Landing テーブル作成（テーブルごとに 1 回だけ）
--
-- ・初回ロード用の別手順は不要。Debezium のスナップショット (__OP = 'r') も
--   その後の変更 (c/u/d) も同じ S3 パスに出力されるため、
--   テーブル作成後は 2. の COPY INTO を流すだけでよい。
--
-- ・業務カラムは定義しない。最初の COPY INTO で Schema Evolution により自動追加される。
--
-- ・メタカラムは最初から作っておく（重要）。
--   - 型を推論に任せず確実に決めるため
--     （例: __TRANSACTION_TOTAL_ORDER を NUMBER、__SOURCE_COMMIT_LSN を VARCHAR に固定）
--   - INCLUDE_METADATA で値を入れる列（__CDC_SYNCED / __SOURCE_FILE / __SOURCE_ROW_NUMBER）は
--     テーブルに事前に存在している必要があるため
--
-- ・LandingSync の landing_table_manager._build_initial_create_table_sql の構成に
--   __SOURCE_FILE / __SOURCE_ROW_NUMBER を加えたもの。
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_SCHEMA_CHANGE_ALTER (
  RECORD_METADATA            VARIANT,        -- topic / key / op / source / transaction などの生メタデータ
  __OP                       VARCHAR,        -- r / c / u / d
  __DELETED                  VARCHAR,        -- 'true' / 'false'（Compaction の削除フラグ列。型推定に任せないため事前作成）
  __SOURCE_TS_MS             NUMBER(38,0),   -- ソース DB での変更時刻 (epoch ms)
  __TRANSACTION_ID           VARCHAR,
  __TRANSACTION_TOTAL_ORDER  NUMBER(38,0),   -- トランザクション内の順序
  __SOURCE_COMMIT_LSN        VARCHAR,        -- SQL Server。Oracle の場合は __SOURCE_COMMIT_SCN
  __CDC_SYNCED               TIMESTAMP_NTZ,  -- Snowflake への取り込み時刻（COPY INTO の INCLUDE_METADATA で設定）
  __SOURCE_FILE              VARCHAR,        -- 取り込み元ファイル（ステージからの相対パス）。取り込み済み判定にも使う
  __SOURCE_ROW_NUMBER        NUMBER(38,0)    -- ファイル内の行番号（ファイル内はコミット順）
)
ENABLE_SCHEMA_EVOLUTION = TRUE;

-- テーブルオーナー以外のロールでロードする場合は EVOLVE SCHEMA 権限が必要
-- GRANT EVOLVE SCHEMA ON TABLE KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_SCHEMA_CHANGE_ALTER TO ROLE <ROLE>;


-- -----------------------------------------------------------------------------
-- 2. COPY INTO（ファイルを古い順に 1 つずつ取り込む。繰り返し実行する）
--
-- ・なぜ 1 ファイルずつか（重要）
--   COPY INTO にフォルダを指定すると、複数ファイルが並列にロードされ順序が保証されない。
--   Schema Evolution は「最初にその列を持ってきたファイルの値」で列の型を決め、以後変わらないため、
--   並列だと新しいファイルが先に評価されて型が変わる可能性がある。
--   ソース DB での変更順どおりに列追加・型決定させるため、ファイル名順（= 出力時刻順）に
--   FILES = ('...') で 1 ファイルずつ COPY する。
--
-- ・ファイル名は Camel が "<yyyyMMddHHmmssSSS>-<exchangeId>.jsonl.gz" で出力するため、
--   パスの文字列順 = 出力時刻順。テーブルごとの出力は Camel 内で直列なので、ファイル間の順序 = コミット順。
--   （旧形式 "<exchangeId>.jsonl.gz" のファイルは名前順 = 時刻順にならないので対象外にすること）
--
-- ・取り込み済みファイルはスキップする（重要）
--   - Landing の __SOURCE_FILE に既にあるファイルは COPY 対象から除外する（期限なし）。
--   - さらに COPY INTO 自体もロード履歴（テーブルのメタデータ、64 日保持）で取り込み済みファイルを
--     自動スキップするので、同じブロックを何度流しても重複取り込みされない。
--   - 遅れて置かれた古い時刻のファイルも、未取り込みであれば次回実行時に取り込まれる
--     （その場合だけ順序は前後する。Landing の行の物理順に依存しないこと → 4. を参照）。
--
-- ・同じテーブルへのこのブロックを同時に複数実行しない（前回の実行が終わってから次を流す）。
--
-- ・ON_ERROR はデフォルトの ABORT_STATEMENT のままにする。
--   エラーのあったファイルで処理が止まる（以降のファイルも取り込まない）ので、
--   型の不一致などに気付ける & 順序を飛ばして先へ進まない。
--
-- ・重複スキップは「ファイル単位」。Debezium の再起動などで同じイベントが
--   別ファイルに出力された場合は重複して入るため、Compaction 側で重複排除・順序付けする（4. を参照）。
--
-- ・MATCH_BY_COLUMN_NAME: JSON のトップレベルのキーと列名を突き合わせる。
--   ファイル側にしか無いキーは Schema Evolution で列追加、ファイル側に無い列は NULL。
--
-- ・INCLUDE_METADATA: MATCH_BY_COLUMN_NAME と併用して、ファイルに含まれない値を列に設定する。
--
-- ・テーブルごとに変える箇所: LIST のパス、Landing テーブル名（3 か所）
-- -----------------------------------------------------------------------------
EXECUTE IMMEDIATE $$
DECLARE
  loaded INTEGER DEFAULT 0;
  files RESULTSET;
BEGIN
  -- ステージ上のファイル一覧（name は 's3://<bucket>/<相対パス>' 形式）
  LIST @KAFKA_DB.KAFKA_SCHEMA.COMMON_STAGE/sqlserver-cdc-testDB.cdc_streaming_test.SCHEMA_CHANGE_ALTER/
    PATTERN = '.*/[0-9]{17}-[^/]*\\.jsonl\\.gz';

  files := (
    WITH staged AS (
      SELECT REGEXP_REPLACE("name", '^s3://[^/]+/', '') AS rel_path
      FROM TABLE(RESULT_SCAN(LAST_QUERY_ID()))
    )
    SELECT rel_path
    FROM staged
    WHERE rel_path NOT IN (
      SELECT DISTINCT __SOURCE_FILE
      FROM KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_SCHEMA_CHANGE_ALTER
      WHERE __SOURCE_FILE IS NOT NULL
    )
    ORDER BY rel_path          -- dt=yyyyMMdd/yyyyMMddHHmmssSSS-... なので文字列順 = 時刻順
  );

  FOR f IN files DO
    EXECUTE IMMEDIATE
      'COPY INTO KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_SCHEMA_CHANGE_ALTER
       FROM @KAFKA_DB.KAFKA_SCHEMA.COMMON_STAGE
       FILES = (''' || f.rel_path || ''')
       FILE_FORMAT = (TYPE = JSON COMPRESSION = AUTO)
       MATCH_BY_COLUMN_NAME = CASE_INSENSITIVE
       INCLUDE_METADATA = (
         __CDC_SYNCED = METADATA$START_SCAN_TIME,
         __SOURCE_FILE = METADATA$FILENAME,
         __SOURCE_ROW_NUMBER = METADATA$FILE_ROW_NUMBER
       )';
    loaded := loaded + 1;
  END FOR;

  RETURN 'copied files: ' || loaded;
END;
$$;


-- -----------------------------------------------------------------------------
-- 3. 確認
-- -----------------------------------------------------------------------------
DESC TABLE KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_SCHEMA_CHANGE_ALTER;   -- 業務カラムが追加され、型が想定どおりか（特に日付・時刻・DECIMAL）

-- ソース DB での変更順に並べる（順序キーは 4. を参照）
SELECT *
FROM KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_SCHEMA_CHANGE_ALTER
ORDER BY
  __SOURCE_COMMIT_LSN,
  RECORD_METADATA:source:change_lsn::VARCHAR,
  RECORD_METADATA:source:event_serial_no::NUMBER;

-- どのファイルが取り込まれた / スキップされたか
SELECT file_name, status, row_count, first_error_message, last_load_time
FROM TABLE(INFORMATION_SCHEMA.COPY_HISTORY(
  TABLE_NAME => 'KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_SCHEMA_CHANGE_ALTER',
  START_TIME => DATEADD(HOUR, -24, CURRENT_TIMESTAMP())
));


-- -----------------------------------------------------------------------------
-- 4. 取り込み順の考慮（重要）
--
-- ・Landing テーブルへ入る順序 ≠ ソース DB での変更順。
--   - Camel はテーブルごとに 10,000 件 / 60 秒単位でファイルを出力し、ファイル内はコミット順。
--   - 2. で古い順に 1 ファイルずつ取り込むので、通常はファイル順 = コミット順で入る。
--   - ただし完全には保証されない
--     （遅れて置かれた古い時刻のファイル、エラーで後から再ロードしたファイル、
--       Debezium の再起動で同じイベントが再出力された場合、等）。
--   - __CDC_SYNCED（取り込み時刻）や行の物理順で「最新」を判定してはいけない。
--
-- ・方針: Landing は append-only の履歴として、入った順序は気にしない。
--   「どれが最新か」は読み出し側（Compaction）でソース DB の順序キーを使って決める。
--
-- ・順序キー
--   SQL Server:
--     __SOURCE_COMMIT_LSN            コミット順（'0000002c:000014c0:0003' 形式。固定長 16 進なので文字列ソートで正しく並ぶ）
--     source:change_lsn              同一トランザクション内の変更順
--     source:event_serial_no         同一 change_lsn 内の順（主キー更新時などに複数イベントになる）
--   Oracle:
--     __SOURCE_COMMIT_SCN            コミット順。VARCHAR なので必ず NUMBER にキャストして比較する
--                                    （文字列のままだと '999' > '1000' になり順序が壊れる）
--     __TRANSACTION_TOTAL_ORDER      同一トランザクション内の順
--     source:scn                     スナップショット等で transaction が null の場合の補助
--
-- ・スナップショット (__OP = 'r') は transaction が null で、全行同じ LSN/SCN になるが、
--   1 主キー 1 行なので順序付けの問題にはならない。
--
-- ・同じイベントが重複して入った場合（Debezium の再起動等）も、
--   順序キーが同じ行のうち 1 行だけ残せば重複排除になる。
-- -----------------------------------------------------------------------------

-- 例: 主キーごとの最新状態（SQL Server。主キー = id）
SELECT *
FROM KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_SCHEMA_CHANGE_ALTER
QUALIFY ROW_NUMBER() OVER (
  PARTITION BY id
  ORDER BY
    __SOURCE_COMMIT_LSN DESC,
    RECORD_METADATA:source:change_lsn::VARCHAR DESC NULLS LAST,
    RECORD_METADATA:source:event_serial_no::NUMBER DESC NULLS LAST
) = 1;
-- __OP = 'd' の行が最新なら、その主キーは削除済み（物理削除なら Target から除外、論理削除ならフラグ化）

-- Oracle の場合の ORDER BY
--   ORDER BY
--     TRY_TO_NUMBER(__SOURCE_COMMIT_SCN) DESC,
--     __TRANSACTION_TOTAL_ORDER DESC NULLS LAST,
--     TRY_TO_NUMBER(RECORD_METADATA:source:scn::VARCHAR) DESC NULLS LAST


-- -----------------------------------------------------------------------------
-- 5. DDL イベントの取り込み（繰り返し実行する）
--
-- ・S3 の出力先: <topic-prefix>-DDL/dt=yyyyMMdd/<yyyyMMddHHmmssSSS>-<exchangeId>.jsonl.gz
--   1 行 = 1 DDL イベント: {"ddl": "...", "tableChanges": [...], "source": {...}, "transaction": {...}}
--   コネクタ単位で 1 か所に出力されるため、DDL テーブルもコネクタ単位で 1 つ（全テーブル分が入る）。
--
-- ・Landing と違い列構成が固定なので Schema Evolution は使わない。
--   COPY の SELECT 変換で必要な値を列に展開する。
--   列の型が取り込み順に左右されないため、Landing のような 1 ファイルずつの逐次ロードは不要。
--
-- ・ddl と tableChanges の違い
--   - DDL          : ソース DB で実行された DDL 文そのもの。
--                    スナップショット時の CREATE イベントでは空文字になる。
--   - TABLECHANGES : Debezium が解析した変更後のテーブル定義（列名・型・桁数・NULL 可否・主キー）。
--                    スナップショット時も入る。型変更・列名変更の検知や、
--                    Landing の列の型が正しいかの突き合わせにはこちらを使う。
--
-- ・取り込み済みファイルはロード履歴（64 日保持）で自動スキップされるので、何度流しても重複しない。
-- -----------------------------------------------------------------------------
-- 列構成は Compaction が読む DDL テーブル（Snowflake Kafka Connector が作る形）に合わせる。
-- Compaction は DDL / TS_MS / TABLECHANGES / DATABASENAME を参照する。__ で始まる列は補助列。
CREATE TABLE IF NOT EXISTS KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_DDL (
  RECORD_METADATA      VARIANT,        -- {"transaction": ...}（無い場合は null）
  TABLECHANGES         ARRAY,          -- 変更後のテーブル定義（1 イベントで複数テーブルの場合あり）
  SOURCE               VARIANT,        -- Debezium の source メタデータ
  DATABASENAME         VARCHAR,        -- source:db
  TS_MS                NUMBER(38,0),   -- ソース DB での DDL 実行時刻 (epoch ms, source:ts_ms)
  DDL                  VARCHAR,        -- 実行された DDL 文（スナップショット時は空）
  SCHEMANAME           VARCHAR,        -- source:schema
  __SOURCE_COMMIT_LSN  VARCHAR,        -- SQL Server。Oracle の場合は source:commit_scn
  __CDC_SYNCED         TIMESTAMP_NTZ,  -- Snowflake への取り込み時刻
  __SOURCE_FILE        VARCHAR,
  __SOURCE_ROW_NUMBER  NUMBER(38,0)
);

COPY INTO KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_DDL (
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
  FROM @KAFKA_DB.KAFKA_SCHEMA.COMMON_STAGE/sqlserver-cdc-DDL/
)
PATTERN = '.*/[0-9]{17}-[^/]*\\.jsonl\\.gz'
FILE_FORMAT = (TYPE = JSON COMPRESSION = AUTO);

-- 確認: DDL 履歴をソース DB での実行順に
SELECT
  TS_MS,
  __SOURCE_COMMIT_LSN,
  SOURCE:table::VARCHAR AS source_table,
  tc.value:type::VARCHAR           AS change_type,   -- CREATE / ALTER / DROP
  tc.value:id::VARCHAR             AS table_id,
  DDL
FROM KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_DDL,
     LATERAL FLATTEN(INPUT => TABLECHANGES, OUTER => TRUE) tc
ORDER BY __SOURCE_COMMIT_LSN, __SOURCE_FILE, __SOURCE_ROW_NUMBER;

-- 確認: テーブルごとの最新の列定義（Landing の DESC TABLE と型を突き合わせる用）
SELECT
  tc.value:id::VARCHAR                  AS table_id,
  col.value:name::VARCHAR               AS column_name,
  col.value:typeName::VARCHAR           AS type_name,
  col.value:length::NUMBER              AS length,
  col.value:scale::NUMBER               AS scale,
  col.value:optional::BOOLEAN           AS nullable,
  col.value:position::NUMBER            AS position
FROM KAFKA_DB.KAFKA_SCHEMA.STG_LOAD_S3_TO_SNOWFLAKE_DDL d,
     LATERAL FLATTEN(INPUT => d.TABLECHANGES) tc,
     LATERAL FLATTEN(INPUT => tc.value:table:columns) col
QUALIFY DENSE_RANK() OVER (
  PARTITION BY tc.value:id::VARCHAR
  ORDER BY d.__SOURCE_COMMIT_LSN DESC, d.__SOURCE_FILE DESC, d.__SOURCE_ROW_NUMBER DESC
) = 1
ORDER BY table_id, position;
