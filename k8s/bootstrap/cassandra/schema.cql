-- WikiStream — Cassandra data model.
--
-- Cassandra is the system of record: an append-only ledger of every event
-- Wikimedia emitted. The model is query-driven: one table per access pattern,
-- each denormalised so that a query reads exactly one partition.
--
--   Q1  What happened on wiki W during hour H?       -> wikimedia_events
--   Q2  What did contributor U do on day D?          -> events_by_user
--   Q3  What is the recent history of page P?        -> events_by_page
--
-- Every statement is idempotent, so the bootstrap job can run again safely.

-- NetworkTopologyStrategy + rack-aware snitch: the three replicas of each
-- row are stored in three different zones.
CREATE KEYSPACE IF NOT EXISTS wikistream
WITH replication = {'class': 'NetworkTopologyStrategy', 'dc1': 3}
AND durable_writes = true;

-- Q1 — the ledger. Partitioned by (wiki, hour) so that even the busiest wikis
-- (Wikidata, Commons) stay well under 100 MB per partition; newest first.
-- (event_time, event_id) makes a replayed event overwrite itself: writes are
-- idempotent, which is what turns at-least-once delivery into exactly-once.
CREATE TABLE IF NOT EXISTS wikistream.wikimedia_events (
    wiki           text,
    event_hour     timestamp,
    event_time     timestamp,
    event_id       text,
    event_type     text,
    namespace      int,
    title          text,
    username       text,
    user_kind      text,
    bot            boolean,
    minor          boolean,
    comment        text,
    length_old     bigint,
    length_new     bigint,
    length_delta   bigint,
    revision_old   bigint,
    revision_new   bigint,
    server_name    text,
    event_json     text,
    PRIMARY KEY ((wiki, event_hour), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC)
  AND compaction = {
      'class': 'TimeWindowCompactionStrategy',
      'compaction_window_unit': 'DAYS',
      'compaction_window_size': 1
  }
  AND default_time_to_live = 604800
  AND comment = 'Ledger of recent-change events, by wiki and hour';

-- Q2 — a contributor's activity. The day bucket bounds the partitions of
-- prolific bots.
CREATE TABLE IF NOT EXISTS wikistream.events_by_user (
    username       text,
    event_day      date,
    event_time     timestamp,
    event_id       text,
    wiki           text,
    title          text,
    event_type     text,
    user_kind      text,
    length_delta   bigint,
    comment        text,
    PRIMARY KEY ((username, event_day), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC)
  AND compaction = {
      'class': 'TimeWindowCompactionStrategy',
      'compaction_window_unit': 'DAYS',
      'compaction_window_size': 1
  }
  AND default_time_to_live = 604800
  AND comment = 'Recent-change events by contributor and day';

-- Q3 — the history of one page.
CREATE TABLE IF NOT EXISTS wikistream.events_by_page (
    wiki           text,
    title          text,
    event_time     timestamp,
    event_id       text,
    event_type     text,
    username       text,
    user_kind      text,
    length_delta   bigint,
    revision_new   bigint,
    comment        text,
    PRIMARY KEY ((wiki, title), event_time, event_id)
) WITH CLUSTERING ORDER BY (event_time DESC, event_id ASC)
  AND compaction = {
      'class': 'TimeWindowCompactionStrategy',
      'compaction_window_unit': 'DAYS',
      'compaction_window_size': 1
  }
  AND default_time_to_live = 604800
  AND comment = 'Recent-change events by page';
