-- Source (normalized) tables.
CREATE TABLE IF NOT EXISTS orders (
    id          TEXT PRIMARY KEY,
    customer    TEXT NOT NULL,
    status      TEXT NOT NULL DEFAULT 'open',
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE TABLE IF NOT EXISTS order_items (
    id       BIGSERIAL PRIMARY KEY,
    order_id TEXT NOT NULL REFERENCES orders(id),
    sku      TEXT NOT NULL,
    qty      INT NOT NULL,
    price_c  BIGINT NOT NULL
);

-- Change log modelling the Postgres logical-replication stream. In production a
-- CDC connector (Debezium/pgoutput) reads the WAL; here triggers emit the same
-- ordered change events into a table with a monotonic lsn. The projector consumes
-- this exactly as it would a replication slot.
CREATE TABLE IF NOT EXISTS wal (
    lsn      BIGSERIAL PRIMARY KEY,
    xid      BIGINT NOT NULL DEFAULT txid_current(),  -- the producing transaction
    tbl      TEXT NOT NULL,
    op       TEXT NOT NULL,           -- insert | update | delete
    key      TEXT NOT NULL,           -- order_id the change belongs to
    payload  JSONB NOT NULL,
    committed_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE INDEX IF NOT EXISTS wal_lsn ON wal (lsn);

-- Read-model store: denormalized order documents. Models a MongoDB collection;
-- the prod adapter writes the same documents to Mongo via motor.
CREATE TABLE IF NOT EXISTS read_models (
    order_id     TEXT PRIMARY KEY,
    doc          JSONB NOT NULL,
    src_lsn      BIGINT NOT NULL,      -- the lsn this document reflects
    projected_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);

-- Projector checkpoint: the last lsn applied. Advanced in the same transaction
-- as the document write so the projection is exactly-once against the log.
CREATE TABLE IF NOT EXISTS projector_checkpoint (
    id       INT PRIMARY KEY DEFAULT 1,
    last_lsn BIGINT NOT NULL DEFAULT 0
);
INSERT INTO projector_checkpoint (id, last_lsn) VALUES (1, 0) ON CONFLICT DO NOTHING;

-- Triggers that emit change events into the wal for both source tables.
CREATE OR REPLACE FUNCTION emit_wal() RETURNS trigger AS $$
DECLARE k TEXT;
BEGIN
    IF TG_TABLE_NAME = 'orders' THEN
        k := COALESCE(NEW.id, OLD.id);
    ELSE
        k := COALESCE(NEW.order_id, OLD.order_id);
    END IF;
    INSERT INTO wal (tbl, op, key, payload)
    VALUES (TG_TABLE_NAME, lower(TG_OP), k, to_jsonb(COALESCE(NEW, OLD)));
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS orders_wal ON orders;
CREATE TRIGGER orders_wal AFTER INSERT OR UPDATE OR DELETE ON orders
    FOR EACH ROW EXECUTE FUNCTION emit_wal();
DROP TRIGGER IF EXISTS items_wal ON order_items;
CREATE TRIGGER items_wal AFTER INSERT OR UPDATE OR DELETE ON order_items
    FOR EACH ROW EXECUTE FUNCTION emit_wal();
