BEGIN;

CREATE TABLE IF NOT EXISTS inventory_hold_releases (
    session_id text NOT NULL,
    seat_id    text NOT NULL,
    hold_id    text NOT NULL,
    PRIMARY KEY (session_id, seat_id, hold_id),
    FOREIGN KEY (session_id, seat_id) REFERENCES inventory_seats (session_id, seat_id)
);

COMMIT;
