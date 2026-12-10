-- Horizontal fragmentation of EVENT records by campus (local logical fragmentation: one PostgreSQL instance).
-- Fragment predicate: fragment_k = SELECT * FROM events WHERE campus = <campus_k>
-- Re-runnable: drops and rebuilds schema "frag" from the current public.events.
DROP SCHEMA IF EXISTS frag CASCADE;
CREATE SCHEMA frag;

-- Allocation catalog: which fragment holds which campus, and where it would live.
CREATE TABLE frag.catalog (
  campus        TEXT PRIMARY KEY,
  fragment_name TEXT NOT NULL UNIQUE,
  host          TEXT NOT NULL
);
INSERT INTO frag.catalog VALUES
  ('North Campus', 'frag.events_north',   'site A (here: same PostgreSQL instance)'),
  ('South Campus', 'frag.events_south',   'site B (here: same PostgreSQL instance)'),
  ('Test Lab',     'frag.events_testlab', 'site A (here: same PostgreSQL instance)');

CREATE TABLE frag.events_north   (LIKE public.events INCLUDING ALL);
CREATE TABLE frag.events_south   (LIKE public.events INCLUDING ALL);
CREATE TABLE frag.events_testlab (LIKE public.events INCLUDING ALL);
-- The CHECK constraints ARE the fragment predicates: a row can only live in its own fragment.
ALTER TABLE frag.events_north   ADD CONSTRAINT fragment_predicate CHECK (campus = 'North Campus');
ALTER TABLE frag.events_south   ADD CONSTRAINT fragment_predicate CHECK (campus = 'South Campus');
ALTER TABLE frag.events_testlab ADD CONSTRAINT fragment_predicate CHECK (campus = 'Test Lab');

INSERT INTO frag.events_north   SELECT * FROM public.events WHERE campus = 'North Campus';
INSERT INTO frag.events_south   SELECT * FROM public.events WHERE campus = 'South Campus';
INSERT INTO frag.events_testlab SELECT * FROM public.events WHERE campus = 'Test Lab';

-- Reconstruction: global relation = UNION ALL of the fragments.
CREATE VIEW frag.events_all AS
  SELECT * FROM frag.events_north UNION ALL
  SELECT * FROM frag.events_south UNION ALL
  SELECT * FROM frag.events_testlab;

-- Localization: a campus name resolves to exactly one fragment.
CREATE FUNCTION frag.fragment_of(p_campus TEXT) RETURNS TEXT
  LANGUAGE sql STABLE AS $$ SELECT fragment_name FROM frag.catalog WHERE campus = p_campus $$;
