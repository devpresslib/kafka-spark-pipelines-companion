o.order_id = p.order_id
AND p.captured_at >= o.placed_at
AND p.captured_at < o.placed_at + INTERVAL 30 MINUTES
