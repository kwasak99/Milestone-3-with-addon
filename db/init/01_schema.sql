-- PostgreSQL is the source of truth. Constraints here are the last line of defense.
CREATE TABLE events (
  id              SERIAL PRIMARY KEY,
  name            TEXT NOT NULL UNIQUE,
  campus          TEXT NOT NULL,
  capacity        INT  NOT NULL CHECK (capacity > 0),
  confirmed_count INT  NOT NULL DEFAULT 0 CHECK (confirmed_count >= 0),
  is_test_fixture BOOLEAN NOT NULL DEFAULT FALSE,
  -- RULE 1 (hard stop): the database refuses any update that oversells an event.
  CONSTRAINT confirmed_within_capacity CHECK (confirmed_count <= capacity)
);

CREATE TABLE attendees (
  id           SERIAL PRIMARY KEY,
  student_code TEXT NOT NULL UNIQUE CHECK (student_code ~ '^S[0-9]{5}$'),
  full_name    TEXT NOT NULL
);

CREATE TABLE reservations (
  id          UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  request_id  UUID NOT NULL UNIQUE,                    -- RULE 3: idempotency key
  event_id    INT  NOT NULL REFERENCES events(id),
  attendee_id INT  NOT NULL REFERENCES attendees(id),
  status      TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','CONFIRMED','REJECTED')),
  reason      TEXT,
  created_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
  updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- RULE 2: one attendee, one live (pending or confirmed) reservation per event.
-- REJECTED rows are excluded so a rejected person may try again.
CREATE UNIQUE INDEX one_active_reservation_per_attendee_event
  ON reservations (event_id, attendee_id) WHERE status IN ('PENDING','CONFIRMED');
CREATE INDEX reservations_status_created ON reservations (status, created_at);
