-- 002_seed_catalogue.sql — product reference derived from the Cohort_1 feed.
-- Generated from evidence/stage1/profile_normal.json; the flash-sale run derived
-- the identical 26 products. Each product had exactly ONE category and ONE price
-- across all cleanly spelled rows (docs/reports/data_findings.md, F5). Replace with the
-- product master when the web team supplies it. Idempotent (upsert).
SET search_path = kloudkart, public;
INSERT INTO ref_product (product_id, category, list_price_ghs) VALUES
    (9001, 'Phones and Accessories', 341.50),
    (9002, 'Phones and Accessories', 2640.96),
    (9003, 'Phones and Accessories', 963.11),
    (9004, 'Phones and Accessories', 1061.63),
    (9005, 'Phones and Accessories', 631.46),
    (9006, 'Phones and Accessories', 2234.41),
    (9007, 'Phones and Accessories', 660.19),
    (9008, 'Phones and Accessories', 2557.80),
    (9009, 'Appliances', 4605.34),
    (9010, 'Appliances', 4686.22),
    (9011, 'Appliances', 5747.28),
    (9012, 'Appliances', 4347.88),
    (9013, 'Appliances', 6318.49),
    (9014, 'Appliances', 2030.33),
    (9015, 'Fashion', 93.68),
    (9016, 'Fashion', 93.07),
    (9017, 'Fashion', 208.11),
    (9018, 'Fashion', 104.91),
    (9019, 'Fashion', 54.37),
    (9020, 'Fashion', 450.84),
    (9021, 'Groceries', 180.60),
    (9022, 'Groceries', 21.73),
    (9023, 'Groceries', 177.18),
    (9024, 'Groceries', 69.99),
    (9025, 'Groceries', 249.42),
    (9026, 'Groceries', 262.09)
ON CONFLICT (product_id) DO UPDATE SET category = EXCLUDED.category, list_price_ghs = EXCLUDED.list_price_ghs;
