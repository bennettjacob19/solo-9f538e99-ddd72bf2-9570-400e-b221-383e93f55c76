-- 种子数据：2000 张发布单 × 每单 100 条明细 = 20 万行
-- 数据量让明细导出持续 1~3 秒，便于在 /docs 里模拟读表断线

INSERT INTO publish_orders(order_id, order_no, channel, status, created_at)
SELECT g,
       'PO-' || LPAD(g::text, 8, '0'),
       (ARRAY['web','app','partner'])[1 + (g % 3)],
       (ARRAY['DRAFT','PUBLISHED','ROLLBACK'])[1 + (g % 3)],
       now() - (g || ' minute')::interval
FROM generate_series(1, 2000) AS g;

INSERT INTO publish_order_details(detail_id, order_id, sku, quantity, unit_price, created_at)
SELECT g,
       1 + (g % 2000),
       'SKU-' || (1000 + (g % 500)),
       1 + (g % 9),
       ROUND((10 + (g % 90))::numeric, 2),
       now() - (g || ' second')::interval
FROM generate_series(1, 200000) AS g;

ANALYZE publish_orders;
ANALYZE publish_order_details;
