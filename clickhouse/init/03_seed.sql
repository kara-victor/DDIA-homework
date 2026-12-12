INSERT INTO default.events (event_time, event_type, user_id, country, amount)
WITH
    rand(number) % 100 AS event_roll,
    rand(number + 1) % 10000 AS amount_roll,
    multiIf(
        event_roll < 50, 'view',
        event_roll < 75, 'click',
        event_roll < 88, 'add_to_cart',
        event_roll < 98, 'purchase',
        'refund'
    ) AS kind,
    100 + intDiv(amount_roll * amount_roll, 1000) AS amount_cents
SELECT
    toDateTime('2026-09-01 00:00:00', 'UTC') + toIntervalSecond(cityHash64(number) % (91 * 86400)),
    kind,
    number % 100000 + 1,
    arrayElement(['RU', 'KZ', 'BY', 'AM', 'GE'], 1 + cityHash64(number + 2) % 5),
    CAST(if(kind IN ('view', 'click'), 0, amount_cents) AS Decimal(12, 2)) / 100
FROM numbers(10000000);
