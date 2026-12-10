-- SCALE SANDBOX (database fanfest_scale only). Generated fictional data for the index experiment.
-- 20,000 attendees x 20 events each = 400,000 reservations across 100 generated events.
INSERT INTO attendees (student_code, full_name)
  SELECT 'S' || lpad((20000 + g)::text, 5, '0'), 'Generated Student ' || g FROM generate_series(1, 20000) g;
INSERT INTO events (name, campus, capacity, is_test_fixture)
  SELECT 'Generated Event ' || g, (ARRAY['North Campus','South Campus','Test Lab'])[1 + g % 3], 1000000, TRUE
  FROM generate_series(1, 100) g;
INSERT INTO reservations (request_id, event_id, attendee_id, status)
  SELECT gen_random_uuid(), ((a.id + g * 5) % 100) + 1, a.id,
         (ARRAY['CONFIRMED','CONFIRMED','PENDING','REJECTED'])[1 + (a.id + g) % 4]
  FROM attendees a CROSS JOIN generate_series(1, 20) g;
ANALYZE;
