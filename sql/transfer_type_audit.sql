-- Сверка типов успешных событий перед выбором правила оборота.
SELECT transaction_type, COUNT(*) AS events,
       SUM(amount) AS amount_in_minor_units
FROM student__staging.transactions
WHERE status = 'done'
GROUP BY transaction_type
ORDER BY events DESC;
