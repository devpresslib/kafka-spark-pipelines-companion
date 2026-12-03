SELECT hour_utc, orders_placed, paid_orders, captured_cents,
       newest_event_utc, newest_publication_utc
FROM hourly_commerce
ORDER BY hour_utc;
