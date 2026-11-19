BEGIN;

CREATE TABLE IF NOT EXISTS reservation_waitlist (
    entry_id     text PRIMARY KEY,
    queue_order  bigint GENERATED ALWAYS AS IDENTITY UNIQUE,
    customer_id  text NOT NULL,
    session_id   text NOT NULL,
    seat_id      text NOT NULL,
    state        text NOT NULL CHECK (state IN ('WAITING', 'OFFERED', 'WITHDRAWN', 'CLOSED'))
);

CREATE UNIQUE INDEX IF NOT EXISTS reservation_waitlist_waiting_customer
    ON reservation_waitlist (session_id, seat_id, customer_id) WHERE state = 'WAITING';

CREATE INDEX IF NOT EXISTS reservation_waitlist_seat_head
    ON reservation_waitlist (session_id, seat_id, queue_order) WHERE state = 'WAITING';

CREATE INDEX IF NOT EXISTS reservation_waitlist_session_customer
    ON reservation_waitlist (session_id, customer_id, queue_order);

COMMIT;
