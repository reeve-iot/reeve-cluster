namespace Reeve.Cluster.Migrations;

internal static class ClusterMigrationScripts
{
    public static string CreateHistory { get; } =
        """
        DO $EFHistory$
        BEGIN
            IF pg_catalog.to_regclass('reeve_cluster."__ClusterMigrationsHistory"') IS NULL THEN
                BEGIN
                    DO $EF$
        BEGIN
            IF NOT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'reeve_cluster') THEN
                CREATE SCHEMA reeve_cluster;
            END IF;
        END $EF$;
                EXCEPTION WHEN duplicate_schema OR duplicate_table OR duplicate_object OR unique_violation THEN
                    NULL;
                END;
                PERFORM 1 FROM pg_catalog.pg_class LIMIT 1;
                BEGIN
                    CREATE TABLE IF NOT EXISTS reeve_cluster."__ClusterMigrationsHistory" (
            "MigrationId" character varying(150) NOT NULL,
            "ProductVersion" character varying(32) NOT NULL,
            CONSTRAINT "PK___ClusterMigrationsHistory" PRIMARY KEY ("MigrationId")
        );
                EXCEPTION WHEN duplicate_schema OR duplicate_table OR duplicate_object OR unique_violation THEN
                    NULL;
                END;
                PERFORM 1 FROM pg_catalog.pg_class LIMIT 1;
            END IF;
        END $EFHistory$;

        """;

    public static IReadOnlyList<ClusterMigrationScript> Migrations { get; } =
    [
        new(
            "20261104120816_ClusterInitialBaseline",
            [
                """
                DO $EF$
                BEGIN
                    IF NOT EXISTS(SELECT 1 FROM pg_namespace WHERE nspname = 'reeve_cluster') THEN
                        CREATE SCHEMA reeve_cluster;
                    END IF;
                END $EF$;

                """,
                """
                CREATE SEQUENCE reeve_cluster.change_log_seq START WITH 1 INCREMENT BY 1 NO CYCLE;

                """,
                """
                CREATE SEQUENCE reeve_cluster.member_epoch START WITH 1 INCREMENT BY 1 NO CYCLE;

                """,
                """
                CREATE SEQUENCE reeve_cluster.owned_token START WITH 1 INCREMENT BY 1 NO CYCLE;

                """,
                """
                CREATE TABLE reeve_cluster.budget (
                    key text NOT NULL,
                    window_start timestamp with time zone NOT NULL,
                    used integer NOT NULL,
                    window_end timestamp with time zone NOT NULL DEFAULT ('infinity'),
                    CONSTRAINT budget_pkey PRIMARY KEY (key, window_start)
                );

                """,
                """
                CREATE TABLE reeve_cluster.budget_id (
                    key text NOT NULL,
                    window_start timestamp with time zone NOT NULL,
                    id text NOT NULL,
                    CONSTRAINT budget_id_pkey PRIMARY KEY (key, window_start, id)
                );

                """,
                """
                CREATE TABLE reeve_cluster.change_ack (
                    id boolean NOT NULL,
                    acked_seq bigint NOT NULL,
                    CONSTRAINT change_ack_pkey PRIMARY KEY (id),
                    CONSTRAINT change_ack_acked_seq_check CHECK (acked_seq >= 0),
                    CONSTRAINT change_ack_id_check CHECK (id)
                );

                """,
                """
                CREATE TABLE reeve_cluster.change_log (
                    seq bigint NOT NULL,
                    entry_token uuid NOT NULL,
                    xid xid8 NOT NULL,
                    aggregate_type text NOT NULL,
                    aggregate_key text,
                    created_at timestamp with time zone NOT NULL DEFAULT (clock_timestamp()),
                    CONSTRAINT change_log_pkey PRIMARY KEY (seq),
                    CONSTRAINT change_log_aggregate_type_check CHECK (aggregate_type <> '')
                );

                """,
                """
                CREATE TABLE reeve_cluster.change_skip (
                    id bigint GENERATED ALWAYS AS IDENTITY,
                    aggregate_type text NOT NULL,
                    from_seq bigint NOT NULL,
                    until_seq bigint,
                    reason text NOT NULL,
                    opened_by text NOT NULL,
                    opened_at timestamp with time zone NOT NULL DEFAULT (clock_timestamp()),
                    closed_by text,
                    closed_at timestamp with time zone,
                    CONSTRAINT change_skip_pkey PRIMARY KEY (id),
                    CONSTRAINT change_skip_aggregate_type_check CHECK (aggregate_type <> ''),
                    CONSTRAINT change_skip_check CHECK ((closed_by IS NULL) = (closed_at IS NULL)),
                    CONSTRAINT change_skip_from_seq_check CHECK (from_seq > 0)
                );

                """,
                """
                CREATE TABLE reeve_cluster.claim (
                    key text NOT NULL,
                    holder_replica text NOT NULL,
                    holder_epoch bigint NOT NULL,
                    token uuid NOT NULL,
                    expires_at timestamp with time zone NOT NULL,
                    once_mode text,
                    once_effect text,
                    once_ttl interval,
                    completed_at timestamp with time zone,
                    result bytea,
                    result_expires_at timestamp with time zone,
                    CONSTRAINT claim_pkey PRIMARY KEY (key),
                    CONSTRAINT claim_once_mode_check CHECK (once_mode IN ('at_most_once', 'at_least_once')),
                    CONSTRAINT claim_once_shape CHECK ((once_mode IS NULL AND once_effect IS NULL AND once_ttl IS NULL AND completed_at IS NULL) OR (once_mode IS NOT NULL AND once_effect IS NOT NULL AND once_ttl IS NOT NULL)),
                    CONSTRAINT claim_result_shape CHECK ((result IS NULL) = (result_expires_at IS NULL))
                );

                """,
                """
                CREATE TABLE reeve_cluster.cluster (
                    id boolean NOT NULL DEFAULT (true),
                    protocol_floor integer NOT NULL DEFAULT (0),
                    version_floor text,
                    horizon_seq bigint NOT NULL DEFAULT (0),
                    floor_moved_by text,
                    floor_moved_at timestamp with time zone,
                    CONSTRAINT cluster_pkey PRIMARY KEY (id),
                    CONSTRAINT cluster_horizon_seq_check CHECK (horizon_seq >= 0),
                    CONSTRAINT cluster_id_check CHECK (id)
                );

                """,
                """
                CREATE TABLE reeve_cluster.command (
                    id bigint GENERATED ALWAYS AS IDENTITY,
                    kind text NOT NULL,
                    key text NOT NULL,
                    idempotency_key text NOT NULL,
                    payload bytea NOT NULL,
                    state text NOT NULL,
                    taken_token bigint,
                    taken_at timestamp with time zone,
                    result bytea,
                    error text,
                    created_at timestamp with time zone NOT NULL DEFAULT (now()),
                    completed_at timestamp with time zone,
                    CONSTRAINT command_pkey PRIMARY KEY (id),
                    CONSTRAINT command_idempotency UNIQUE (kind, key, idempotency_key),
                    CONSTRAINT command_completed_at_shape CHECK (state NOT IN ('pending', 'taken') OR completed_at IS NULL),
                    CONSTRAINT command_error_shape CHECK (error IS NULL OR (state = 'done' AND result IS NULL)),
                    CONSTRAINT command_state CHECK (state IN ('pending', 'taken', 'done', 'in_doubt', 'expired')),
                    CONSTRAINT command_taken_at_shape CHECK ((taken_token IS NULL) = (taken_at IS NULL)),
                    CONSTRAINT command_token_shape CHECK ((state IN ('pending', 'expired')) = (taken_token IS NULL))
                );

                """,
                """
                CREATE TABLE reeve_cluster.counter (
                    key text NOT NULL,
                    value bigint NOT NULL,
                    updated_at timestamp with time zone NOT NULL DEFAULT (now()),
                    CONSTRAINT counter_pkey PRIMARY KEY (key)
                );

                """,
                """
                CREATE TABLE reeve_cluster.fence_history (
                    replica_id text NOT NULL,
                    epoch bigint NOT NULL,
                    trigger text NOT NULL,
                    fenced_at timestamp with time zone NOT NULL DEFAULT (clock_timestamp()),
                    span interval NOT NULL,
                    CONSTRAINT fence_history_pkey PRIMARY KEY (replica_id, epoch)
                );

                """,
                """
                CREATE TABLE reeve_cluster.member (
                    replica_id text NOT NULL,
                    epoch bigint NOT NULL,
                    state text NOT NULL,
                    lease_expires_at timestamp with time zone NOT NULL,
                    serving_since timestamp with time zone,
                    activated_at_seq bigint,
                    applied_seq bigint NOT NULL DEFAULT (0),
                    applied_token uuid,
                    capabilities text[] NOT NULL DEFAULT ('{}'),
                    version text NOT NULL,
                    protocol integer NOT NULL,
                    process_id uuid NOT NULL,
                    CONSTRAINT member_pkey PRIMARY KEY (replica_id),
                    CONSTRAINT member_state_check CHECK (state IN ('joining', 'active', 'fenced', 'draining'))
                );

                """,
                """
                CREATE TABLE reeve_cluster.member_status (
                    replica_id text NOT NULL,
                    epoch bigint NOT NULL,
                    section text NOT NULL,
                    payload jsonb NOT NULL,
                    updated_at timestamp with time zone NOT NULL DEFAULT (clock_timestamp()),
                    CONSTRAINT member_status_pkey PRIMARY KEY (replica_id, epoch, section)
                );

                """,
                """
                CREATE TABLE reeve_cluster.owned (
                    kind text NOT NULL,
                    key text NOT NULL,
                    owner_replica text,
                    owner_epoch bigint,
                    token bigint NOT NULL,
                    updated_at timestamp with time zone NOT NULL DEFAULT (clock_timestamp()),
                    CONSTRAINT owned_pkey PRIMARY KEY (kind, key),
                    CONSTRAINT owned_check CHECK ((owner_replica IS NULL) = (owner_epoch IS NULL))
                );

                """,
                """
                CREATE TABLE reeve_cluster.release_request (
                    kind text NOT NULL,
                    key text NOT NULL,
                    token bigint NOT NULL,
                    requested_at timestamp with time zone NOT NULL,
                    CONSTRAINT release_request_pkey PRIMARY KEY (kind, key)
                );

                """,
                """
                CREATE TABLE reeve_cluster.slot (
                    key text NOT NULL,
                    id text NOT NULL,
                    holder_replica text NOT NULL,
                    holder_epoch bigint NOT NULL,
                    token uuid NOT NULL,
                    expires_at timestamp with time zone NOT NULL,
                    CONSTRAINT slot_pkey PRIMARY KEY (key, id)
                );

                """,
                """
                CREATE INDEX budget_window_end ON reeve_cluster.budget (window_end);

                """,
                """
                CREATE INDEX claim_expires_at ON reeve_cluster.claim (expires_at);

                """,
                """
                CREATE INDEX claim_expires_plain ON reeve_cluster.claim (expires_at) WHERE once_mode IS NULL;

                """,
                """
                CREATE INDEX claim_once_retake ON reeve_cluster.claim (expires_at) WHERE once_mode = 'at_least_once' AND completed_at IS NULL;

                """,
                """
                CREATE INDEX command_active ON reeve_cluster.command (kind, key, created_at, id) WHERE state IN ('pending', 'taken');

                """,
                """
                CREATE INDEX command_finished ON reeve_cluster.command (completed_at) WHERE state IN ('done', 'in_doubt', 'expired');

                """,
                """
                CREATE UNIQUE INDEX command_one_taken ON reeve_cluster.command (kind, key) WHERE state = 'taken';

                """,
                """
                CREATE INDEX owned_owner ON reeve_cluster.owned (owner_replica) WHERE owner_replica IS NOT NULL;

                """,
                """
                INSERT INTO reeve_cluster.cluster (id) VALUES (true);

                """,
                """
                CREATE FUNCTION reeve_cluster.change_log_assign() RETURNS trigger
                LANGUAGE plpgsql AS $$
                BEGIN
                    PERFORM pg_advisory_xact_lock(5928220721301704519);
                    NEW.seq := nextval('reeve_cluster.change_log_seq');
                    NEW.xid := pg_current_xact_id();
                    NEW.entry_token := gen_random_uuid();
                    RETURN NEW;
                END
                $$;

                """,
                """
                CREATE TRIGGER change_log_assign BEFORE INSERT ON reeve_cluster.change_log
                    FOR EACH ROW EXECUTE FUNCTION reeve_cluster.change_log_assign();

                """,
                """
                CREATE FUNCTION reeve_cluster.server_timeline()
                RETURNS bigint
                LANGUAGE sql
                VOLATILE
                AS $$
                    SELECT ('x' || lpad(left(pg_walfile_name(pg_current_wal_insert_lsn()), 8), 16, '0'))::bit(64)::bigint
                $$;

                """,
                """
                CREATE FUNCTION reeve_cluster.owned_touch()
                RETURNS trigger
                LANGUAGE plpgsql
                AS $$
                BEGIN
                    NEW.updated_at := clock_timestamp();
                    RETURN NEW;
                END
                $$;

                """,
                """
                CREATE TRIGGER owned_touch BEFORE UPDATE ON reeve_cluster.owned
                    FOR EACH ROW EXECUTE FUNCTION reeve_cluster.owned_touch();

                """,
                """
                CREATE FUNCTION reeve_cluster.draw_token()
                RETURNS bigint
                LANGUAGE sql
                VOLATILE
                AS $$
                    SELECT reeve_cluster.server_timeline() * 1099511627776 + nextval('reeve_cluster.owned_token')
                $$;

                """,
                """
                CREATE FUNCTION reeve_cluster.owner_is(p_kind text, p_key text, p_token bigint, p_timeline bigint)
                RETURNS boolean
                LANGUAGE plpgsql
                VOLATILE
                AS $$
                DECLARE
                    v_owner text;
                    v_epoch bigint;
                    v_token bigint;
                BEGIN
                    IF reeve_cluster.server_timeline() IS DISTINCT FROM p_timeline THEN
                        RAISE EXCEPTION 'timeline_changed' USING ERRCODE = 'RC002';
                    END IF;

                    SELECT o.owner_replica, o.owner_epoch, o.token
                      INTO v_owner, v_epoch, v_token
                      FROM reeve_cluster.owned o
                     WHERE o.kind = p_kind AND o.key = p_key
                       FOR SHARE;

                    IF NOT FOUND OR v_owner IS NULL OR v_token IS DISTINCT FROM p_token THEN
                        RETURN false;
                    END IF;

                    RETURN EXISTS (SELECT 1
                                     FROM reeve_cluster.member m
                                    WHERE m.replica_id = v_owner
                                      AND m.epoch = v_epoch
                                      AND m.state = 'active'
                                      AND m.lease_expires_at > clock_timestamp());
                END
                $$;

                """,
                """
                CREATE FUNCTION reeve_cluster.assert_owner(p_kind text, p_key text, p_token bigint, p_timeline bigint)
                RETURNS void
                LANGUAGE plpgsql
                VOLATILE
                AS $$
                BEGIN
                    IF NOT reeve_cluster.owner_is(p_kind, p_key, p_token, p_timeline) THEN
                        RAISE EXCEPTION 'ownership_lost' USING ERRCODE = 'RC001';
                    END IF;
                END
                $$;

                """,
                """
                INSERT INTO reeve_cluster.change_ack (id, acked_seq) VALUES (true, 0);

                """,
                """
                CREATE FUNCTION reeve_cluster.cursor_valid(p_seq bigint, p_token uuid) RETURNS boolean
                LANGUAGE sql STABLE AS $$
                    SELECT coalesce(
                        EXISTS (SELECT 1 FROM reeve_cluster.change_log l WHERE l.seq = p_seq AND l.entry_token = p_token)
                        OR (p_seq = 0 AND (SELECT c.horizon_seq = 0 FROM reeve_cluster.cluster c)),
                        false)
                $$;

                """,
                """
                CREATE FUNCTION reeve_cluster.claim_valid(p_key text, p_token uuid)
                RETURNS boolean
                LANGUAGE sql
                VOLATILE
                AS $$
                    SELECT EXISTS (
                        SELECT 1
                          FROM reeve_cluster.claim c
                         WHERE c.key = p_key
                           AND c.token = p_token
                           AND c.expires_at > clock_timestamp()
                           AND EXISTS (SELECT 1
                                         FROM reeve_cluster.member m
                                        WHERE m.replica_id = c.holder_replica
                                          AND m.epoch = c.holder_epoch
                                          AND m.state = 'active'
                                          AND m.lease_expires_at > clock_timestamp()))
                $$;

                """,
                """
                CREATE FUNCTION reeve_cluster.claim_is(p_key text, p_token uuid, p_timeline bigint)
                RETURNS boolean
                LANGUAGE plpgsql
                VOLATILE
                AS $$
                BEGIN
                    IF reeve_cluster.server_timeline() IS DISTINCT FROM p_timeline THEN
                        RAISE EXCEPTION 'timeline_changed' USING ERRCODE = 'RC002';
                    END IF;

                    RETURN reeve_cluster.claim_valid(p_key, p_token);
                END
                $$;

                """,
                """
                CREATE FUNCTION reeve_cluster.assert_claim(p_key text, p_token uuid, p_timeline bigint)
                RETURNS void
                LANGUAGE plpgsql
                VOLATILE
                AS $$
                DECLARE
                    v_holder text;
                    v_epoch bigint;
                    v_token uuid;
                    v_expires timestamptz;
                BEGIN
                    IF reeve_cluster.server_timeline() IS DISTINCT FROM p_timeline THEN
                        RAISE EXCEPTION 'timeline_changed' USING ERRCODE = 'RC002';
                    END IF;

                    SELECT c.holder_replica, c.holder_epoch, c.token, c.expires_at
                      INTO v_holder, v_epoch, v_token, v_expires
                      FROM reeve_cluster.claim c
                     WHERE c.key = p_key
                       FOR SHARE;

                    IF NOT FOUND
                       OR v_token IS DISTINCT FROM p_token
                       OR v_expires <= clock_timestamp()
                       OR NOT EXISTS (SELECT 1
                                        FROM reeve_cluster.member m
                                       WHERE m.replica_id = v_holder
                                         AND m.epoch = v_epoch
                                         AND m.state = 'active'
                                         AND m.lease_expires_at > clock_timestamp()) THEN
                        RAISE EXCEPTION 'claim_lost' USING ERRCODE = 'RC003';
                    END IF;
                END
                $$;

                """,
                """
                CREATE FUNCTION reeve_cluster.slot_valid(p_key text, p_id text, p_token uuid)
                RETURNS boolean
                LANGUAGE sql
                VOLATILE
                AS $$
                    SELECT EXISTS (
                        SELECT 1
                          FROM reeve_cluster.slot s
                         WHERE s.key = p_key
                           AND s.id = p_id
                           AND s.token = p_token
                           AND s.expires_at > clock_timestamp()
                           AND EXISTS (SELECT 1
                                         FROM reeve_cluster.member m
                                        WHERE m.replica_id = s.holder_replica
                                          AND m.epoch = s.holder_epoch
                                          AND m.state IN ('active', 'draining')))
                $$;

                """,
                """
                CREATE FUNCTION reeve_cluster.slot_is(p_key text, p_id text, p_token uuid, p_timeline bigint)
                RETURNS boolean
                LANGUAGE plpgsql
                VOLATILE
                AS $$
                BEGIN
                    IF reeve_cluster.server_timeline() IS DISTINCT FROM p_timeline THEN
                        RAISE EXCEPTION 'timeline_changed' USING ERRCODE = 'RC002';
                    END IF;

                    RETURN reeve_cluster.slot_valid(p_key, p_id, p_token);
                END
                $$;

                """,
                """
                CREATE FUNCTION reeve_cluster.slot_lock(p_key text, p_timeline bigint)
                RETURNS boolean
                LANGUAGE plpgsql
                VOLATILE
                AS $$
                BEGIN
                    IF reeve_cluster.server_timeline() IS DISTINCT FROM p_timeline THEN
                        RAISE EXCEPTION 'timeline_changed' USING ERRCODE = 'RC002';
                    END IF;

                    PERFORM pg_advisory_xact_lock(1397509972, hashtext(p_key));
                    RETURN true;
                END
                $$;

                """,
                """
                CREATE FUNCTION reeve_cluster.assert_slot(p_key text, p_id text, p_token uuid, p_timeline bigint)
                RETURNS void
                LANGUAGE plpgsql
                VOLATILE
                AS $$
                DECLARE
                    v_holder text;
                    v_epoch bigint;
                    v_token uuid;
                    v_expires timestamptz;
                BEGIN
                    IF reeve_cluster.server_timeline() IS DISTINCT FROM p_timeline THEN
                        RAISE EXCEPTION 'timeline_changed' USING ERRCODE = 'RC002';
                    END IF;

                    SELECT s.holder_replica, s.holder_epoch, s.token, s.expires_at
                      INTO v_holder, v_epoch, v_token, v_expires
                      FROM reeve_cluster.slot s
                     WHERE s.key = p_key
                       AND s.id = p_id
                       FOR KEY SHARE;

                    IF NOT FOUND
                       OR v_token IS DISTINCT FROM p_token
                       OR v_expires <= clock_timestamp()
                       OR NOT EXISTS (SELECT 1
                                        FROM reeve_cluster.member m
                                       WHERE m.replica_id = v_holder
                                         AND m.epoch = v_epoch
                                         AND m.state IN ('active', 'draining')) THEN
                        RAISE EXCEPTION 'slot_lost' USING ERRCODE = 'RC004';
                    END IF;
                END
                $$;

                """,
                """
                INSERT INTO reeve_cluster."__ClusterMigrationsHistory" ("MigrationId", "ProductVersion")
                VALUES ('20261104120816_ClusterInitialBaseline', '11.0.0');

                """,
            ]),
    ];
}
