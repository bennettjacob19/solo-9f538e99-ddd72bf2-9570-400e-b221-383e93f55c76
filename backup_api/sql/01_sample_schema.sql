-- 样例业务库：发布单 + 关联明细
-- 备份 API 固定导出这两张表

CREATE TABLE IF NOT EXISTS publish_orders (
    order_id    BIGINT PRIMARY KEY,
    order_no    TEXT        NOT NULL UNIQUE,
    channel     TEXT        NOT NULL,
    status      TEXT        NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS publish_order_details (
    detail_id   BIGINT PRIMARY KEY,
    order_id    BIGINT NOT NULL REFERENCES publish_orders(order_id),
    sku         TEXT   NOT NULL,
    quantity    INTEGER NOT NULL CHECK (quantity > 0),
    unit_price  NUMERIC(12, 2) NOT NULL,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS idx_pod_order ON publish_order_details(order_id);

-- 供 /docs 演示"业务写入照常"：向两张表追加一批新数据
CREATE OR REPLACE FUNCTION demo_business_write(p_orders int DEFAULT 5, p_details_per_order int DEFAULT 20)
RETURNS int
LANGUAGE plpgsql
AS $$
DECLARE
    v_max_order  bigint;
    v_max_detail bigint;
    v_i          int;
    v_d          int;
BEGIN
    SELECT COALESCE(MAX(order_id), 0)  INTO v_max_order  FROM publish_orders;
    SELECT COALESCE(MAX(detail_id), 0) INTO v_max_detail FROM publish_order_details;

    FOR v_i IN 1..p_orders LOOP
        v_max_order := v_max_order + 1;
        INSERT INTO publish_orders(order_id, order_no, channel, status)
        VALUES (v_max_order, 'PO-' || v_max_order,
                (ARRAY['web','app','partner'])[1 + (v_max_order % 3)],
                'PUBLISHED');
        FOR v_d IN 1..p_details_per_order LOOP
            v_max_detail := v_max_detail + 1;
            INSERT INTO publish_order_details(detail_id, order_id, sku, quantity, unit_price)
            VALUES (v_max_detail, v_max_order,
                    'SKU-' || (1000 + (v_max_detail % 500)),
                    1 + (v_max_detail % 9),
                    ROUND((10 + (v_max_detail % 90))::numeric, 2));
        END LOOP;
    END LOOP;

    RETURN p_orders * p_details_per_order;
END;
$$;
