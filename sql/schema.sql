CREATE TABLE commerce_event (
    event_id text PRIMARY KEY,
    order_id text NOT NULL,
    event_type text NOT NULL CHECK (event_type IN ('order_placed', 'payment_captured')),
    occurred_at timestamptz NOT NULL,
    published_at timestamptz NOT NULL CHECK (published_at >= occurred_at),
    amount_cents integer NOT NULL CHECK (amount_cents > 0)
);

CREATE VIEW hourly_commerce AS
SELECT date_trunc('hour', occurred_at AT TIME ZONE 'UTC') AS hour_utc,
       COUNT(DISTINCT order_id) FILTER (WHERE event_type = 'order_placed') AS orders_placed,
       COUNT(DISTINCT order_id) FILTER (WHERE event_type = 'payment_captured') AS paid_orders,
       COALESCE(SUM(amount_cents) FILTER (WHERE event_type = 'payment_captured'), 0) AS captured_cents,
       MAX(occurred_at) AT TIME ZONE 'UTC' AS newest_event_utc,
       MAX(published_at) AT TIME ZONE 'UTC' AS newest_publication_utc
FROM commerce_event
GROUP BY 1;
