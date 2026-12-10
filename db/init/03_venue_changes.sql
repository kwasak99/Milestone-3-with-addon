-- Venue-change add-on. PostgreSQL stays the source of truth; Redis only carries work.
ALTER TABLE events ADD COLUMN venue TEXT NOT NULL DEFAULT 'Venue not yet assigned';
ALTER TABLE events ADD COLUMN venue_version INT NOT NULL DEFAULT 0 CHECK (venue_version >= 0);
UPDATE events SET venue = 'Student Center Room 101' WHERE name LIKE 'Miami Heat%';
UPDATE events SET venue = 'Main Hall' WHERE name NOT LIKE 'Miami Heat%';

-- One row per accepted venue change. version is per-event and strictly increasing.
CREATE TABLE venue_changes (
  change_id       UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  event_id        INT  NOT NULL REFERENCES events(id),
  version         INT  NOT NULL CHECK (version >= 1),
  previous_venue  TEXT NOT NULL,
  new_venue       TEXT NOT NULL,
  recipient_count INT  NOT NULL,
  created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
  UNIQUE (event_id, version)
);

-- Preserved recipient set + work record (doubles as the outbox). Written in the SAME transaction as the
-- venue change, so "who should be told" can never disagree with "what changed".
CREATE TABLE notification_tasks (
  task_id           UUID PRIMARY KEY DEFAULT gen_random_uuid(),
  change_id         UUID NOT NULL REFERENCES venue_changes(change_id),
  attendee_id       INT  NOT NULL REFERENCES attendees(id),
  status            TEXT NOT NULL DEFAULT 'PENDING' CHECK (status IN ('PENDING','DELIVERED','FAILED')),
  attempts          INT  NOT NULL DEFAULT 0,
  duplicate_skips   INT  NOT NULL DEFAULT 0,      -- repeated stream messages recognised and ignored
  last_error        TEXT,
  created_at        TIMESTAMPTZ NOT NULL DEFAULT now(),
  last_published_at TIMESTAMPTZ,                  -- NULL = never reached Redis (outbox not yet published)
  delivered_at      TIMESTAMPTZ,
  UNIQUE (change_id, attendee_id)                 -- one task per attendee per change
);
CREATE INDEX notification_tasks_open ON notification_tasks (status, last_published_at);

-- Simulated delivery log (stands in for an email/SMS provider's send log).
CREATE TABLE delivery_log (
  id                 BIGSERIAL PRIMARY KEY,
  change_id          UUID NOT NULL REFERENCES venue_changes(change_id),
  attendee_id        INT  NOT NULL REFERENCES attendees(id),
  event_id           INT  NOT NULL REFERENCES events(id),
  venue_version      INT  NOT NULL,
  new_venue          TEXT NOT NULL,
  outcome            TEXT NOT NULL CHECK (outcome IN ('SUCCESS','FAILED')),
  latest_at_delivery BOOLEAN NOT NULL,            -- was this change still the newest when it was delivered?
  error              TEXT,
  delivered_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
-- THE duplicate guard: at most one SUCCESS per (change, attendee). FAILED attempts may repeat.
CREATE UNIQUE INDEX one_success_per_change_attendee ON delivery_log (change_id, attendee_id) WHERE outcome = 'SUCCESS';
