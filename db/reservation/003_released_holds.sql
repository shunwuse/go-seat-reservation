BEGIN;

ALTER TABLE reservations ADD COLUMN IF NOT EXISTS released boolean NOT NULL DEFAULT false
    CHECK (NOT (confirmed AND released));

COMMIT;
