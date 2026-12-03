SELECT event_id, order_id, event_type, amount_cents,
       to_char(published_at AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS"Z"') AS published_at
FROM commerce_event
WHERE occurred_at >= :'hour_utc'::timestamptz
  AND occurred_at < :'hour_utc'::timestamptz + INTERVAL '1 hour'
ORDER BY event_id;
