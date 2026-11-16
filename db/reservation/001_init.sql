BEGIN;

CREATE TABLE reservations (
    reservation_id text PRIMARY KEY,
    customer_id    text NOT NULL,
    session_id     text NOT NULL,
    seat_id        text NOT NULL,
    hold_id        text NOT NULL,
    expires_at     timestamptz NOT NULL,
    confirmed      boolean NOT NULL DEFAULT false
);

COMMIT;
