-- Recent-change event history. The day bucket keeps partitions bounded and
-- supports the common query: all events for a wiki on a given day.
CREATE KEYSPACE IF NOT EXISTS wikistream
WITH replication = {'class': 'SimpleStrategy', 'replication_factor': 3};

CREATE TABLE IF NOT EXISTS wikistream.wikimedia_events (
    wiki text,
    event_day date,
    event_time timestamp,
    event_id text,
    title text,
    username text,
    bot boolean,
    server_url text,
    comment text,
    latitude double,
    longitude double,
    event_json text,
    PRIMARY KEY ((wiki, event_day), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC);
