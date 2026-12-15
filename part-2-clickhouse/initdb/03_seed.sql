-- 10M synthetic events over 3 full months: 2026-09-01 .. 2026-11-30 (91 days, UTC).
--
-- rand(N): the argument is ignored except that it makes each call a distinct
-- expression. Identical calls are computed once per row, so rand(1) used in two
-- places is the same value, while rand(1) and rand(2) are independent.
INSERT INTO analytics.events (event_time, event_type, user_id, country, amount)
WITH
    rand(1) % 100          AS type_roll,
    rand(2) % 100000 + 1   AS uid,
    -- Hash of the user, so every user always belongs to the same country.
    cityHash64(uid) % 100  AS country_roll,
    -- Time of day ~ Normal(15:00, sd 6 h), wrapped into 0..86399 s:
    -- afternoon peak, night trough at about 1/3.5 of it.
    toUInt32(3 * 86400 + 15 * 3600 + randNormal(0, 6 * 3600)) % 86400 AS sec_of_day
SELECT
    toDateTime('2026-09-01 00:00:00') + (rand(3) % 91) * 86400 + sec_of_day AS event_time,

    -- Weights 55/25/10/8/2 %.
    multiIf(type_roll < 55, 'view',
            type_roll < 80, 'click',
            type_roll < 90, 'add_to_cart',
            type_roll < 98, 'purchase',
                            'refund') AS event_type,

    uid AS user_id,

    -- Weights 25/14/12/10/10/8/7/6/4/4 %.
    multiIf(country_roll < 25, 'US',
            country_roll < 39, 'DE',
            country_roll < 51, 'GB',
            country_roll < 61, 'FR',
            country_roll < 71, 'IN',
            country_roll < 79, 'BR',
            country_roll < 86, 'JP',
            country_roll < 92, 'CA',
            country_roll < 96, 'NL',
                               'PL') AS country,

    -- view/click: 0. Others: lognormal (sigma = 1) = per-type median
    -- * LogNormal(0, 1), scaled by a per-country price level. randLogNormal needs
    -- constant parameters, hence the median multiplier instead of a per-row mu.
    -- Rounded to whole cents as an integer first, because a direct
    -- Float64 -> Decimal cast truncates (12.34 -> 12.33).
    if(event_type IN ('view', 'click'),
       toDecimal64(0, 2),
       toDecimal64(toInt64(round(100
           * multiIf(event_type = 'add_to_cart', 30,
                     event_type = 'purchase',    50,
                                                 40)  -- refund
           * randLogNormal(0, 1.0)
           * transform(country,
                       ['US', 'DE', 'GB', 'FR', 'IN', 'BR', 'JP', 'CA', 'NL', 'PL'],
                       [1.00, 0.90, 0.95, 0.85, 0.30, 0.40, 1.10, 0.95, 0.90, 0.55],
                       1.0))), 2) / 100
    ) AS amount
FROM numbers(10000000);
