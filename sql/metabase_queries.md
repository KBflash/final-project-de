# Запросы Metabase

При настройке переменных `date_filter` и `currency_filter` в Metabase выберите тип Field Filter и свяжите их соответственно с `student__dwh.global_metrics.date_update` и `currency_from`. Квадратные скобки делают фильтры необязательными. Дашборд должен передавать общие значения фильтров всем четырём вопросам.

## Оборот по датам и валютам

```sql
SELECT date_update, currency_from, SUM(amount_total) AS amount_usd
FROM student__dwh.global_metrics
WHERE 1=1 [[AND {{date_filter}}]] [[AND {{currency_filter}}]]
GROUP BY 1, 2 ORDER BY 1, 2
```

## Среднее транзакций на отправителя за день

```sql
SELECT date_update, currency_from, avg_transactions_per_account
FROM student__dwh.global_metrics
WHERE 1=1 [[AND {{date_filter}}]] [[AND {{currency_filter}}]]
ORDER BY 1, 2
```

## Уникальные отправители в день

```sql
SELECT date_update, currency_from, cnt_accounts_make_transactions
FROM student__dwh.global_metrics
WHERE 1=1 [[AND {{date_filter}}]] [[AND {{currency_filter}}]]
ORDER BY 1, 2
```

## Общий оборот в USD

```sql
SELECT SUM(amount_total) AS amount_usd
FROM student__dwh.global_metrics
WHERE 1=1 [[AND {{date_filter}}]] [[AND {{currency_filter}}]]
```

Сумма количества уникальных аккаунтов за несколько дней не равна числу уникальных аккаунтов за весь период. Эти запросы показывают дневной разрез.
