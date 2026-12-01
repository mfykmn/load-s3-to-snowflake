-- =============================================================================
-- Snowflake から S3 を読むための初期設定（Storage Integration / Stage）
--
-- ※ 上から一括実行しないこと。STEP 2 と STEP 4 の間で AWS 側の作業（STEP 3）が必要。
--    詳細は S3認証設定.md を参照。
--
-- ロール:
--   STEP 1〜4 は ACCOUNTADMIN（または CREATE INTEGRATION 権限を持つロール）で実行する。
--   STEP 5 以降を別ロールで実行する場合は STEP 4 の後に以下を実行:
--     GRANT USAGE ON INTEGRATION s3_int TO ROLE <ROLE>;
--
-- 前提: KAFKA_DB.KAFKA_SCHEMA が作成済み
--
-- 置き換え: 実行前に以下の <...> を自分の環境の値に置き換える
--   <S3_BUCKET>      : Camel の出力先 S3 バケット名
--   <AWS_ACCOUNT_ID> : IAM ロールを作成する AWS アカウント ID
-- =============================================================================


-- -----------------------------------------------------------------------------
-- STEP 1. Storage Integration 作成（Snowflake）
--
-- ・STORAGE_AWS_ROLE_ARN はダミー値で作成し、STEP 4 で更新する。
-- ・CREATE OR REPLACE は使わないこと。作り直すと External ID が変わり、
--   STEP 3 の trust policy を設定し直す必要がある。
-- -----------------------------------------------------------------------------
CREATE STORAGE INTEGRATION IF NOT EXISTS s3_int
  TYPE = EXTERNAL_STAGE
  STORAGE_PROVIDER = 'S3'
  ENABLED = TRUE
  STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::0:role/role_name'
  STORAGE_ALLOWED_LOCATIONS = ('s3://<S3_BUCKET>/');


-- -----------------------------------------------------------------------------
-- STEP 2. IAM ロール作成に必要な値を取得（Snowflake）
--
-- 結果の以下 2 つを控える:
--   STORAGE_AWS_IAM_USER_ARN  → trust-policy.json の Principal.AWS
--   STORAGE_AWS_EXTERNAL_ID   → trust-policy.json の Condition.StringEquals."sts:ExternalId"
-- -----------------------------------------------------------------------------
DESC INTEGRATION s3_int;


-- -----------------------------------------------------------------------------
-- STEP 3. ★ ここで一旦止めて AWS 側の作業 ★
--
--   1) trust-policy.json に STEP 2 の値を記入
--   2) IAM ロール test-cdc-copy-role を作成（trust policy 付き）
--   3) cdc-read-s3-policy.json（S3 読み取り権限）をロールに付与
--
--   コマンドは S3認証設定.md の「3. AWS 側でロール作成」を参照。
-- -----------------------------------------------------------------------------


-- -----------------------------------------------------------------------------
-- STEP 4. Storage Integration に本物のロール ARN を設定（Snowflake）
-- -----------------------------------------------------------------------------
ALTER STORAGE INTEGRATION s3_int
  SET STORAGE_AWS_ROLE_ARN = 'arn:aws:iam::<AWS_ACCOUNT_ID>:role/test-cdc-copy-role';

-- External ID が STEP 3 で trust policy に書いた値と一致していることを確認
DESC INTEGRATION s3_int;


-- -----------------------------------------------------------------------------
-- STEP 5. Stage 作成（Snowflake）
-- -----------------------------------------------------------------------------
USE KAFKA_DB.KAFKA_SCHEMA;
CREATE STAGE IF NOT EXISTS COMMON_STAGE
  URL='s3://<S3_BUCKET>/'
  STORAGE_INTEGRATION=s3_int
  FILE_FORMAT=(TYPE=JSON COMPRESSION=AUTO);


-- -----------------------------------------------------------------------------
-- STEP 6. 疎通確認（Snowflake）
--
-- ・S3 上のファイル一覧が表示されれば設定完了。
-- ・権限エラー（Access Denied / AssumeRole 失敗）の場合の確認ポイント:
--   - DESC INTEGRATION の External ID / IAM User ARN が trust policy と一致しているか
--   - cdc-read-s3-policy.json のバケット名が正しいか
--   - バケットが SSE-KMS 暗号化なら、ロールに kms:Decrypt が必要
-- ・確認できたら s3-to-landing-snowflake.sql へ進む。
-- -----------------------------------------------------------------------------
LIST @KAFKA_DB.KAFKA_SCHEMA.COMMON_STAGE;
