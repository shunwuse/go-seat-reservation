BEGIN;

CREATE TABLE inventory_sessions (
    session_id text PRIMARY KEY
);

CREATE TABLE inventory_seats (
    session_id text NOT NULL REFERENCES inventory_sessions (session_id),
    seat_id    text NOT NULL,
    hold_id    text,
    expires_at timestamptz,
    booked     boolean NOT NULL DEFAULT false,
    PRIMARY KEY (session_id, seat_id),
    CHECK ((hold_id IS NULL) = (expires_at IS NULL)),
    CHECK (NOT booked OR hold_id IS NOT NULL)
);

CREATE TABLE inventory_hold_operations (
    session_id   text NOT NULL,
    operation_id text NOT NULL,
    seat_id      text NOT NULL,
    hold_id      text,
    expires_at   timestamptz,
    PRIMARY KEY (session_id, operation_id),
    FOREIGN KEY (session_id, seat_id) REFERENCES inventory_seats (session_id, seat_id),
    CHECK ((hold_id IS NULL) = (expires_at IS NULL))
);

COMMIT;
