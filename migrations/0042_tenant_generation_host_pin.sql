-- Additive relay door extension. This migration must never be edited after
-- deployment. Legacy binaries still use the same communities table: the
-- trigger therefore serializes their host writers as well as new replicas.
CREATE FUNCTION enforce_tenant_generation_host_pin_v1() RETURNS TRIGGER
LANGUAGE plpgsql AS $tenant_pin$
DECLARE
    target UUID;
    old_host TEXT;
    new_host TEXT;
    host_key TEXT;
BEGIN
    IF TG_OP = 'UPDATE' THEN
        IF NEW.id IS DISTINCT FROM OLD.id THEN
            RAISE EXCEPTION 'community identity is immutable'
                USING ERRCODE = 'check_violation';
        END IF;
        IF NEW.host IS NOT DISTINCT FROM OLD.host
           AND NEW.archived_at IS NOT DISTINCT FROM OLD.archived_at
           AND NEW.deleted_at IS NOT DISTINCT FROM OLD.deleted_at
           AND NEW.deletion_state IS NOT DISTINCT FROM OLD.deletion_state
           AND NEW.deletion_fence_generation IS NOT DISTINCT FROM OLD.deletion_fence_generation THEN
            RETURN NEW;
        END IF;
    END IF;
    IF TG_OP = 'INSERT' THEN
        target := NEW.id;
        new_host := lower(NEW.host);
    ELSIF TG_OP = 'DELETE' THEN
        target := OLD.id;
        old_host := lower(OLD.host);
    ELSE
        target := OLD.id;
        old_host := lower(OLD.host);
        new_host := lower(NEW.host);
    END IF;
    -- Same ordering as deletion's native fence: community first, then hosts.
    -- Readers hold its shared counterpart before host lookup. The stored
    -- host's lower-case form is exactly the lookup equality domain; invalid
    -- unnormalized rows cannot resolve through the normalized row-zero lookup.
    PERFORM pg_catalog.pg_advisory_xact_lock(public.community_deletion_lock_key(target));
    FOR host_key IN SELECT DISTINCT key FROM unnest(ARRAY[old_host, new_host]) AS keys(key)
                    WHERE key IS NOT NULL ORDER BY key LOOP
        PERFORM pg_catalog.pg_advisory_xact_lock(
            pg_catalog.hashtextextended('buzz.tenant.host.v1/' || host_key, 0));
    END LOOP;
    IF TG_OP = 'DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END
$tenant_pin$;
CREATE TRIGGER tenant_generation_host_pin_v1
BEFORE INSERT OR UPDATE OR DELETE ON communities
FOR EACH ROW EXECUTE FUNCTION enforce_tenant_generation_host_pin_v1();
