"""Daily source ingestion and independent daily mart for the final project."""
import csv
import glob
import os
import tempfile
import urllib.request
from datetime import datetime, timedelta

import psycopg2
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.sensors.external_task import ExternalTaskSensor

DATA = os.environ.get("FINAL_DATA_DIR", "/opt/airflow/data")
DB = dict(host=os.environ.get("GP_HOST", "greenplum"), port=5432, dbname="de", user="student",
          password=os.environ.get("GP_PASSWORD", "/RF7s4G4YDk1/aBjOptSdkgAFl78m/fI"))


def load_day(ds, **_):
    os.makedirs(DATA, exist_ok=True)
    for name in ["currencies_history.csv"] + ["transactions_batch_%s.csv" % i for i in range(1, 11)]:
        path = os.path.join(DATA, name)
        if not os.path.exists(path):
            temp_path = path + ".part"
            urllib.request.urlretrieve("https://storage.yandexcloud.net/final-project/" + name, temp_path)
            os.replace(temp_path, path)
    files = sorted(glob.glob(os.path.join(DATA, "transactions_batch_*.csv")))
    if len(files) != 10:
        raise RuntimeError("Expected 10 transaction batches, found %s" % len(files))
    rates = os.path.join(DATA, "currencies_history.csv")
    with psycopg2.connect(**DB) as conn, conn.cursor() as cur:
        cur.execute("DELETE FROM student__staging.transactions WHERE transaction_dt >= %s::date AND transaction_dt < %s::date + 1", (ds, ds))
        with tempfile.TemporaryFile(mode="w+", encoding="utf-8", newline="") as temp:
            writer = csv.writer(temp)
            total = 0
            for name in files:
                with open(name, encoding="utf-8-sig", newline="") as source:
                    reader = csv.reader(source)
                    header = next(reader)
                    if header != ['operation_id','account_number_from','account_number_to','currency_code','country','status','transaction_type','amount','transaction_dt']:
                        raise ValueError("Unexpected header in " + name)
                    for row in reader:
                        if row[8][:10] == ds:
                            writer.writerow(row)
                            total += 1
            temp.seek(0)
            cur.copy_expert("COPY student__staging.transactions FROM STDIN WITH CSV", temp)
        cur.execute("DELETE FROM student__staging.currencies WHERE date_update = %s", (ds,))
        with open(rates, encoding="utf-8-sig", newline="") as source, tempfile.TemporaryFile(mode="w+", encoding="utf-8", newline="") as temp:
            reader = csv.DictReader(source)
            writer = csv.writer(temp)
            for row in reader:
                if row['date_update'] == ds:
                    writer.writerow([row['currency_code'], row['currency_code_with'], row['date_update'], row['currency_with_div']])
            temp.seek(0)
            cur.copy_expert("COPY student__staging.currencies FROM STDIN WITH CSV", temp)
        cur.execute("DELETE FROM student__staging.load_audit WHERE day=%s", (ds,))
        cur.execute("INSERT INTO student__staging.load_audit VALUES (%s,%s)", (ds,total))
        print("Loaded %s transactions for %s" % (total, ds))


def build_mart(ds, **_):
    with psycopg2.connect(**DB) as conn, conn.cursor() as cur:
        cur.execute("SELECT count(*) FROM student__staging.load_audit WHERE day=%s", (ds,))
        if cur.fetchone()[0] != 1:
            raise ValueError("Staging was not loaded for " + ds)
        # A successful transfer can appear more than once; retain one done event
        # per operation, currency and account pair on its completion day.
        base = """WITH successful AS (
            SELECT DISTINCT ON (operation_id, currency_code, account_number_from, account_number_to)
                   operation_id, currency_code, account_number_from, account_number_to, amount, transaction_dt
            FROM student__staging.transactions
            WHERE transaction_dt::date=%s AND status='done'
              AND transaction_type IN ('sbp_incoming','sbp_outgoing',
                  'transfer_incoming','transfer_outgoing',
                  'c2b_partner_incoming','c2b_partner_outgoing')
              AND account_number_from>=0 AND account_number_to>=0
            ORDER BY operation_id, currency_code, account_number_from, account_number_to, transaction_dt
        ) """
        cur.execute(base + """SELECT t.currency_code, count(*) FROM successful t
            LEFT JOIN student__staging.currencies c ON c.currency_code=t.currency_code
              AND c.currency_code_with='420' AND c.date_update=t.transaction_dt::date
            WHERE t.currency_code <> '420' AND (c.currency_code_div IS NULL OR c.currency_code_div=0)
            GROUP BY t.currency_code""", (ds,))
        missing = cur.fetchall()
        if missing:
            raise ValueError("Missing or zero USD exchange rates: %r" % (missing,))
        cur.execute("DELETE FROM student__dwh.global_metrics WHERE date_update = %s", (ds,))
        cur.execute(base + """INSERT INTO student__dwh.global_metrics
            SELECT t.transaction_dt::date, t.currency_code,
              round(sum((abs(t.amount::numeric) / 100) / CASE WHEN t.currency_code='420' THEN 1 ELSE c.currency_code_div END),4),
              count(*), round(count(*)::numeric / nullif(count(DISTINCT t.account_number_from),0),4),
              count(DISTINCT t.account_number_from)
            FROM successful t
            LEFT JOIN student__staging.currencies c ON c.currency_code=t.currency_code
               AND c.currency_code_with='420' AND c.date_update=t.transaction_dt::date
            GROUP BY t.transaction_dt::date,t.currency_code""", (ds,))


args = {'owner': 'student', 'retries': 1, 'retry_delay': timedelta(minutes=2)}
with DAG('final_source_to_staging', start_date=datetime(2022,10,1), schedule_interval='@daily',
         catchup=False, max_active_runs=1, default_args=args, tags=['final-project']) as dag:
    PythonOperator(task_id='load_daily_source', python_callable=load_day)

with DAG('final_staging_to_mart', start_date=datetime(2022,10,1), schedule_interval='@daily',
         catchup=False, max_active_runs=1, default_args=args, tags=['final-project']) as dag:
    ready = ExternalTaskSensor(task_id='wait_for_source', external_dag_id='final_source_to_staging',
                               external_task_id='load_daily_source', mode='reschedule',
                               poke_interval=60, timeout=21600, allowed_states=['success'], failed_states=['failed'])
    ready >> PythonOperator(task_id='build_daily_metrics', python_callable=build_mart)
