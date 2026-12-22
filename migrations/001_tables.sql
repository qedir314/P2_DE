-- The results, and everything the consumer needs to carry on after a restart.
-- Times are timestamptz and speeds numeric, so nothing is rounded. There are no
-- timestamps of our own, such as updated_at: they would differ on every run.

CREATE TABLE window_results (
    window_start timestamptz NOT NULL,
    entity_id    text        NOT NULL,
    window_end   timestamptz NOT NULL,
    event_count  integer     NOT NULL CHECK (event_count > 0),
    sum_speed    numeric     NOT NULL,
    avg_speed    numeric     NOT NULL,
    PRIMARY KEY (window_start, entity_id)
);

-- Events that arrived after their window had closed. The Kafka partition and offset are
-- for tracing only: they change when messages are sent again, so a comparison of results
-- has to leave them out.
CREATE TABLE late_events (
    event_id          uuid        PRIMARY KEY,
    entity_id         text        NOT NULL,
    event_time        timestamptz NOT NULL,
    speed_kmh         numeric     NOT NULL,
    window_start      timestamptz NOT NULL,
    newest_event_time timestamptz NOT NULL,  -- of the station, when the event arrived
    kafka_partition   integer     NOT NULL,
    kafka_offset      bigint      NOT NULL
);

-- Messages that failed validation, identified by their place in Kafka.
CREATE TABLE dead_letters (
    topic           text    NOT NULL,
    kafka_partition integer NOT NULL,
    kafka_offset    bigint  NOT NULL,
    payload         bytea,  -- the original bytes, since broken text may not fit a text column
    reason          text    NOT NULL,
    detail          text    NOT NULL,
    sent_at         timestamptz,
    PRIMARY KEY (topic, kafka_partition, kafka_offset)
);

-- Every event that has been counted or set aside as late.
CREATE TABLE processed_events (
    event_id uuid PRIMARY KEY
);

CREATE TABLE entity_watermarks (
    entity_id         text PRIMARY KEY,
    newest_event_time timestamptz  -- empty until the station's first event
);
