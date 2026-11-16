BEGIN;

CREATE TABLE reservation_hold_intents (
    reservation_id text PRIMARY KEY,
    customer_id    text NOT NULL,
    session_id     text NOT NULL,
    seat_id        text NOT NULL
);

COMMIT;
