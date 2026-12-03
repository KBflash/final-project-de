#!/usr/bin/env python3
"""Check completeness and structure of the actual course S3 files."""
import csv
import json
import sys
from collections import Counter
from pathlib import Path

root = Path(sys.argv[1] if len(sys.argv) > 1 else 'data')
expected = ('operation_id', 'account_number_from', 'account_number_to', 'currency_code',
            'country', 'status', 'transaction_type', 'amount', 'transaction_dt')
rate_fields = ('currency_code', 'currency_code_with', 'date_update', 'currency_with_div')
by_day, by_status, done_types = Counter(), Counter(), Counter()
files = []
for index in range(1, 11):
    path = root / f'transactions_batch_{index}.csv'
    with path.open(encoding='utf-8-sig', newline='') as source:
        rows = csv.DictReader(source)
        if tuple(rows.fieldnames or ()) != expected:
            raise ValueError(f'Unexpected transaction header: {path}')
        total = 0
        for row in rows:
            by_day[row['transaction_dt'][:10]] += 1
            by_status[row['status']] += 1
            if row['status'] == 'done':
                done_types[row['transaction_type']] += 1
            total += 1
        files.append({'file': path.name, 'rows': total})
rate_path = root / 'currencies_history.csv'
rate_days = Counter()
rate_pairs = Counter()
with rate_path.open(encoding='utf-8-sig', newline='') as source:
    rows = csv.DictReader(source)
    if tuple(rows.fieldnames or ()) != rate_fields:
        raise ValueError(f'Unexpected currency header: {rate_path}')
    for row in rows:
        rate_days[row['date_update']] += 1
        rate_pairs[(row['date_update'], row['currency_code'], row['currency_code_with'])] += 1
result = {
    'transaction_files': files,
    'transaction_rows': sum(by_day.values()),
    'transaction_rows_by_day': dict(sorted(by_day.items())),
    'statuses': dict(sorted(by_status.items())),
    'done_rows_by_type': dict(sorted(done_types.items())),
    'rate_rows': sum(rate_days.values()),
    'rate_first_day': min(rate_days, default=None),
    'rate_last_day': max(rate_days, default=None),
    'duplicate_rate_keys': sum(n - 1 for n in rate_pairs.values() if n > 1),
}
print(json.dumps(result, ensure_ascii=False, indent=2))
