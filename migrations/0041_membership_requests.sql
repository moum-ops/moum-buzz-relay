-- Additive admission workflow; existing member and invite migrations remain immutable.
CREATE TABLE membership_requests (
    community_id uuid NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    id uuid NOT NULL,
    mode text NOT NULL CHECK (mode IN ('key', 'information')),
    state text NOT NULL DEFAULT 'pending_review' CHECK (state IN
      ('pending_review','awaiting_public_key','pending_key_review','approved','rejected','cancelled','expired')),
    name text NOT NULL,
    reason text NOT NULL,
    contact text NOT NULL,
    target_pubkey text,
    policy_version text,
    receipt_hash text NOT NULL,
    key_token_hash text,
    key_token_expires_at timestamptz,
    revision bigint NOT NULL DEFAULT 1,
    created_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL DEFAULT now() + interval '7 days',
    updated_at timestamptz NOT NULL DEFAULT now(),
    processed_by text,
    roster_pending boolean NOT NULL DEFAULT false,
    roster_signer_pubkey text,
    PRIMARY KEY (community_id, id),
    CHECK (target_pubkey IS NULL OR target_pubkey ~ '^[0-9a-f]{64}$')
);
CREATE INDEX membership_requests_pending ON membership_requests(community_id, state, created_at);
CREATE TABLE membership_request_rate (
    community_id uuid NOT NULL REFERENCES communities(id) ON DELETE CASCADE,
    bucket bigint NOT NULL,
    scope text NOT NULL,
    attempts integer NOT NULL,
    PRIMARY KEY (community_id, bucket, scope)
);

SELECT attach_community_write_fence('membership_requests');
SELECT attach_community_write_fence('membership_request_rate');
