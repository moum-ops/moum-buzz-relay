-- Durable intent to rebuild the relay-authoritative kind:39000 snapshot.
-- Triggers make the intent atomic with every SQL writer (including the reaper).
CREATE TABLE channel_metadata_publication (
    community_id UUID NOT NULL,
    channel_id UUID NOT NULL,
    revision BIGINT NOT NULL DEFAULT 1 CHECK (revision > 0),
    published_revision BIGINT NOT NULL DEFAULT 0 CHECK (published_revision >= 0 AND published_revision <= revision),
    next_attempt_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (community_id, channel_id),
    FOREIGN KEY (community_id, channel_id) REFERENCES channels(community_id, id) ON DELETE CASCADE
);
SELECT attach_community_write_fence('channel_metadata_publication'::regclass);

CREATE INDEX channel_metadata_publication_pending ON channel_metadata_publication(next_attempt_at)
    WHERE published_revision < revision;

CREATE FUNCTION enqueue_channel_metadata_publication() RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.deleted_at IS NOT NULL THEN
        DELETE FROM channel_metadata_publication WHERE community_id = NEW.community_id AND channel_id = NEW.id;
        RETURN NEW;
    END IF;
    INSERT INTO channel_metadata_publication(community_id, channel_id)
    VALUES (NEW.community_id, NEW.id)
    ON CONFLICT (community_id, channel_id) DO UPDATE
    SET revision = channel_metadata_publication.revision + 1, next_attempt_at = now();
    RETURN NEW;
END;
$$;
CREATE TRIGGER channel_metadata_publication_insert AFTER INSERT ON channels
    FOR EACH ROW EXECUTE FUNCTION enqueue_channel_metadata_publication();
CREATE TRIGGER channel_metadata_publication_update
    AFTER UPDATE OF name, description, channel_type, visibility, topic, purpose, archived_at, ttl_seconds, ttl_deadline, deleted_at ON channels
    FOR EACH ROW WHEN (
        (OLD.name, OLD.description, OLD.channel_type, OLD.visibility, OLD.topic, OLD.purpose, OLD.archived_at, OLD.ttl_seconds, OLD.ttl_deadline, OLD.deleted_at)
        IS DISTINCT FROM
        (NEW.name, NEW.description, NEW.channel_type, NEW.visibility, NEW.topic, NEW.purpose, NEW.archived_at, NEW.ttl_seconds, NEW.ttl_deadline, NEW.deleted_at)
    ) EXECUTE FUNCTION enqueue_channel_metadata_publication();

-- One bounded recovery pass also covers an interruption before this migration.
INSERT INTO channel_metadata_publication(community_id, channel_id)
SELECT ch.community_id, ch.id FROM channels ch JOIN communities c ON c.id=ch.community_id
WHERE ch.deleted_at IS NULL AND c.archived_at IS NULL AND c.deleted_at IS NULL
  AND community_write_allowed(ch.community_id);
