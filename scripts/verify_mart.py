"""Сверка витрины с независимым расчётом из исходных CSV.

Для подключения задать GP_HOST, GP_PORT, GP_DATABASE, GP_USER и GP_PASSWORD.
Период по умолчанию соответствует загруженной учебной выборке.
"""
import csv
import os
from collections import defaultdict
from datetime import date
from decimal import Decimal, ROUND_HALF_UP
from pathlib import Path

import psycopg2

ROOT = Path(__file__).resolve().parents[1]
START, END = date(2022, 10, 1), date(2022, 10, 14)
KINDS = {f'{kind}_{direction}' for kind in ('sbp', 'transfer', 'c2b_partner')
         for direction in ('incoming', 'outgoing')}


def expected():
    rates = {}
    with (ROOT / 'data/currencies_history.csv').open(encoding='utf-8-sig', newline='') as f:
        for row in csv.DictReader(f):
            if row['currency_code_with'] == '420':
                key = (row['date_update'], row['currency_code'])
                if key in rates:
                    raise ValueError(f'Повтор курса: {key}')
                rates[key] = Decimal(row['currency_with_div'])
    events = {}
    for path in sorted((ROOT / 'data').glob('transactions_batch_*.csv')):
        with path.open(encoding='utf-8-sig', newline='') as f:
            for row in csv.DictReader(f):
                day = date.fromisoformat(row['transaction_dt'][:10])
                if not (START <= day <= END and row['status'] == 'done'
                        and row['transaction_type'] in KINDS
                        and int(row['account_number_from']) >= 0
                        and int(row['account_number_to']) >= 0):
                    continue
                key = (day, row['operation_id'], row['currency_code'],
                       row['account_number_from'], row['account_number_to'])
                if key not in events or row['transaction_dt'] < events[key]['transaction_dt']:
                    events[key] = row
    groups = defaultdict(lambda: {'amount': Decimal(0), 'count': 0, 'accounts': set()})
    for (day, _, currency, account, _), row in events.items():
        rate = Decimal(1) if currency == '420' else rates[(day.isoformat(), currency)]
        if rate <= 0:
            raise ValueError(f'Некорректный курс {day} {currency}')
        group = groups[(day, currency)]
        group['amount'] += abs(Decimal(row['amount'])) / 100 / rate
        group['count'] += 1
        group['accounts'].add(account)
    quant = Decimal('0.0001')
    return {key: (v['amount'].quantize(quant, rounding=ROUND_HALF_UP), v['count'],
                  (Decimal(v['count']) / len(v['accounts'])).quantize(quant, rounding=ROUND_HALF_UP),
                  len(v['accounts'])) for key, v in groups.items()}


def main():
    config = dict(host=os.getenv('GP_HOST', 'localhost'), port=os.getenv('GP_PORT', '5433'),
                  dbname=os.getenv('GP_DATABASE', 'de'), user=os.getenv('GP_USER', 'student'),
                  password=os.environ['GP_PASSWORD'])
    with psycopg2.connect(**config) as conn, conn.cursor() as cur:
        cur.execute('SELECT date_update, currency_from, amount_total, cnt_transactions, '
                    'avg_transactions_per_account, cnt_accounts_make_transactions '
                    'FROM student__dwh.global_metrics WHERE date_update BETWEEN %s AND %s', (START, END))
        actual = {}
        for day, currency, amount, count, average, accounts in cur.fetchall():
            key = (day, currency)
            if key in actual:
                raise AssertionError(f'Повтор строки витрины: {key}')
            actual[key] = (amount, count, average, accounts)
    reference = expected()
    def differs(key):
        left, right = reference.get(key), actual.get(key)
        if left is None or right is None:
            return True
        # PostgreSQL и Decimal округляют промежуточное деление с разной
        # точностью; допускаем не более одной единицы последнего знака.
        return left[1:] != right[1:] or abs(left[0] - right[0]) > Decimal('0.0001')

    errors = [(key, reference.get(key), actual.get(key)) for key in sorted(reference.keys() | actual.keys())
              if differs(key)]
    if errors:
        for error in errors:
            print(error)
        raise SystemExit(f'Расхождения: {len(errors)}')
    print(f'Проверены {len(actual)} строк витрины за {START} — {END}; '
          'сумма отличается не более чем на 0,0001, остальные поля совпали точно.')


if __name__ == '__main__':
    main()
