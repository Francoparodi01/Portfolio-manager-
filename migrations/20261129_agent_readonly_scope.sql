-- Agent read-only scope: layer 2 of the SQL explorer P1 (29/11/2026).
--
-- Layer 1 (code) validates the parse tree. This layer makes the database itself refuse
-- other owners' rows and every table outside the allowlist, even if layer 1 had a hole:
-- the agent connects as quantia_agent_ro, which can only read agent_scope views, and each
-- view filters by the owner bound to the *role* (current_user), not to a session setting.
--
-- Run as the database owner (psql variables are required):
--   docker compose exec -T db psql -U quantia -d quantia -v ON_ERROR_STOP=1 ^
--     -v agent_password=... -v owner_chat_id=... -v include_legacy_null=true ^
--     -f - < migrations/20261129_agent_readonly_scope.sql
-- Idempotent: re-running updates the password and the binding.

\set ON_ERROR_STOP on
BEGIN;

CREATE SCHEMA IF NOT EXISTS agent_scope;
REVOKE ALL ON SCHEMA agent_scope FROM PUBLIC;

CREATE TABLE IF NOT EXISTS agent_scope.owner_binding (
    role_name           text PRIMARY KEY,
    owner_chat_id       bigint NOT NULL,
    include_legacy_null boolean NOT NULL DEFAULT false,
    created_at          timestamptz NOT NULL DEFAULT now()
);
REVOKE ALL ON agent_scope.owner_binding FROM PUBLIC;

DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'quantia_agent_ro') THEN
        CREATE ROLE quantia_agent_ro LOGIN NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT
            NOREPLICATION NOBYPASSRLS;
    END IF;
END $$;
ALTER ROLE quantia_agent_ro PASSWORD :'agent_password';
ALTER ROLE quantia_agent_ro SET default_transaction_read_only = on;
ALTER ROLE quantia_agent_ro SET statement_timeout = '60s';
ALTER ROLE quantia_agent_ro SET search_path = agent_scope;

INSERT INTO agent_scope.owner_binding (role_name, owner_chat_id, include_legacy_null)
VALUES ('quantia_agent_ro', :owner_chat_id, :include_legacy_null)
ON CONFLICT (role_name) DO UPDATE
    SET owner_chat_id = EXCLUDED.owner_chat_id,
        include_legacy_null = EXCLUDED.include_legacy_null;

-- current_user inside a view is the calling role (views do not switch identity), so the
-- binding row is the agent's own and cannot be changed from its session.
CREATE OR REPLACE VIEW agent_scope.decision_log WITH (security_barrier = true) AS
    SELECT t.* FROM public.decision_log t
    JOIN agent_scope.owner_binding b ON b.role_name = current_user
    WHERE t.owner_chat_id = b.owner_chat_id OR (b.include_legacy_null AND t.owner_chat_id IS NULL);

CREATE OR REPLACE VIEW agent_scope.portfolio_snapshots WITH (security_barrier = true) AS
    SELECT t.* FROM public.portfolio_snapshots t
    JOIN agent_scope.owner_binding b ON b.role_name = current_user
    WHERE t.owner_chat_id = b.owner_chat_id OR (b.include_legacy_null AND t.owner_chat_id IS NULL);

CREATE OR REPLACE VIEW agent_scope.broker_fills WITH (security_barrier = true) AS
    SELECT t.* FROM public.broker_fills t
    JOIN agent_scope.owner_binding b ON b.role_name = current_user
    WHERE t.owner_chat_id = b.owner_chat_id OR (b.include_legacy_null AND t.owner_chat_id IS NULL);

CREATE OR REPLACE VIEW agent_scope.position_hold_observations WITH (security_barrier = true) AS
    SELECT t.* FROM public.position_hold_observations t
    JOIN agent_scope.owner_binding b ON b.role_name = current_user
    WHERE t.owner_chat_id = b.owner_chat_id OR (b.include_legacy_null AND t.owner_chat_id IS NULL);

-- The app checks that the role is bound to the chat it answers for. A definer-rights function
-- would switch current_user to the function owner and never find the agent's row, so the
-- lookup goes through a view (current_user stays the caller) and the function is INVOKER.
-- The role sees only its own binding row; the owner_binding table stays unreadable.
CREATE OR REPLACE VIEW agent_scope.my_binding WITH (security_barrier = true) AS
    SELECT b.owner_chat_id, b.include_legacy_null FROM agent_scope.owner_binding b
    WHERE b.role_name = current_user;

CREATE OR REPLACE FUNCTION agent_scope.bound_owner() RETURNS bigint
    LANGUAGE sql STABLE SECURITY INVOKER SET search_path = agent_scope, pg_temp AS
$$ SELECT owner_chat_id FROM agent_scope.my_binding $$;
REVOKE ALL ON FUNCTION agent_scope.bound_owner() FROM PUBLIC;

GRANT USAGE ON SCHEMA agent_scope TO quantia_agent_ro;
GRANT SELECT ON agent_scope.decision_log, agent_scope.portfolio_snapshots,
                agent_scope.broker_fills, agent_scope.position_hold_observations,
                agent_scope.my_binding TO quantia_agent_ro;
GRANT EXECUTE ON FUNCTION agent_scope.bound_owner() TO quantia_agent_ro;

-- Self-check before COMMIT: any failure rolls the whole migration back.
SET LOCAL ROLE quantia_agent_ro;
DO $$
BEGIN
    BEGIN
        PERFORM 1 FROM public.decision_log LIMIT 1;
        RAISE EXCEPTION 'AGENT_ROLE_CAN_READ_PUBLIC_DECISION_LOG';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        PERFORM 1 FROM public.bot_users LIMIT 1;
        RAISE EXCEPTION 'AGENT_ROLE_CAN_READ_BOT_USERS';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    BEGIN
        PERFORM 1 FROM agent_scope.owner_binding LIMIT 1;
        RAISE EXCEPTION 'AGENT_ROLE_CAN_READ_OWNER_BINDING';
    EXCEPTION WHEN insufficient_privilege THEN NULL;
    END;
    IF agent_scope.bound_owner() IS NULL THEN
        RAISE EXCEPTION 'AGENT_ROLE_NOT_BOUND';
    END IF;
    PERFORM count(*) FROM agent_scope.decision_log;
    IF EXISTS (SELECT 1 FROM agent_scope.decision_log d
               WHERE d.owner_chat_id IS DISTINCT FROM agent_scope.bound_owner()
                 AND d.owner_chat_id IS NOT NULL) THEN
        RAISE EXCEPTION 'AGENT_VIEW_LEAKS_OTHER_OWNERS';
    END IF;
    RAISE NOTICE 'agent_scope OK: owner %', agent_scope.bound_owner();
END $$;
RESET ROLE;

COMMIT;
