CREATE SCHEMA IF NOT EXISTS student__staging;
CREATE SCHEMA IF NOT EXISTS student__dwh;
CREATE TABLE IF NOT EXISTS student__staging.transactions (
 operation_id text, account_number_from bigint, account_number_to bigint, currency_code text,
 country text, status text, transaction_type text, amount bigint, transaction_dt timestamp
) DISTRIBUTED BY (currency_code);
CREATE TABLE IF NOT EXISTS student__staging.currencies (
 currency_code text, currency_code_with text, date_update date, currency_code_div numeric(20,8)
) DISTRIBUTED BY (currency_code);
CREATE TABLE IF NOT EXISTS student__dwh.global_metrics (
 date_update date, currency_from text, amount_total numeric(24,4), cnt_transactions bigint,
 avg_transactions_per_account numeric(20,4), cnt_accounts_make_transactions bigint
) DISTRIBUTED BY (currency_from);
CREATE TABLE IF NOT EXISTS student__staging.load_audit (day date, row_count bigint) DISTRIBUTED BY (day);
