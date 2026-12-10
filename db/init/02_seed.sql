-- All data below is fictional. Events are instructional stand-ins, not real scheduled events.
INSERT INTO events (name, campus, capacity, is_test_fixture) VALUES
  ('San Francisco 49ers Fan Watch Party', 'North Campus', 49, FALSE),
  ('Miami Heat Fan Watch Party', 'South Campus', 30, FALSE),
  ('WWE History Night: Ric Flair Career Discussion', 'North Campus', 16, FALSE),
  ('TEST FIXTURE: Concurrency Lab (capacity 5)', 'Test Lab', 5, TRUE),
  ('TEST FIXTURE: Outage Lab (capacity 10)', 'Test Lab', 10, TRUE);

INSERT INTO attendees (student_code, full_name) VALUES
  ('S10001', 'Avery Quill'),
  ('S10002', 'Bram Okoye'),
  ('S10003', 'Cleo Navarro'),
  ('S10004', 'Dev Halloran'),
  ('S10005', 'Elan Whitcombe'),
  ('S10006', 'Farah Lindqvist'),
  ('S10007', 'Gus Aldana'),
  ('S10008', 'Hana Brightwater'),
  ('S10009', 'Ivo Castellan'),
  ('S10010', 'Juno Parkhurst'),
  ('S10011', 'Kofi Merriweather'),
  ('S10012', 'Lena Ostrowski'),
  ('S10013', 'Milo Fenwick'),
  ('S10014', 'Nadia Thorne'),
  ('S10015', 'Orin Valdez'),
  ('S10016', 'Priya Lockhart'),
  ('S10017', 'Quinn Abernathy'),
  ('S10018', 'Rafi Dunmore'),
  ('S10019', 'Sana Kettleby'),
  ('S10020', 'Tomas Greer'),
  ('S10021', 'Uma Pellegrin'),
  ('S10022', 'Vik Harrowgate'),
  ('S10023', 'Wren Doyle'),
  ('S10024', 'Xavi Montrose');
