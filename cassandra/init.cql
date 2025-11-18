CREATE KEYSPACE IF NOT EXISTS de_stream
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 1};

CREATE TABLE IF NOT EXISTS de_stream.events (
  event_id text PRIMARY KEY,
  user_id text,
  event_type text,
  amount double,
  event_time timestamp,
  city text,
  country text
);

