-- Tables used only by the demo handlers and POST /demo/orders. They live in
-- the same database as jobs so that an order and its email job can be saved
-- in one transaction: either both exist or neither does.

CREATE TABLE orders (
    id             BIGINT      GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    customer_email TEXT        NOT NULL,
    item           TEXT        NOT NULL,
    amount_cents   INTEGER     NOT NULL CHECK (amount_cents >= 0),
    created_at     TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- The fake "outbox" of the send_email handler. The primary key on job_id is
-- what makes the handler safe to repeat: delivery is at-least-once, so the
-- same job can run twice, but the second INSERT hits the key and does nothing.
-- No foreign key to jobs on purpose: finished jobs may be purged later, and
-- the record that an email went out must outlive them.
CREATE TABLE sent_emails (
    job_id    BIGINT      PRIMARY KEY,
    recipient TEXT        NOT NULL,
    subject   TEXT        NOT NULL,
    sent_at   TIMESTAMPTZ NOT NULL DEFAULT now()
);
