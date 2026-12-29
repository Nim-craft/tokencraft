-- One row records which copy of the cell may start work. An unnamed cell keeps the
-- behavior of a deployment without a recovery region.
CREATE TABLE public.gateway_cell_ownership (
    singleton boolean PRIMARY KEY DEFAULT true CHECK (singleton),
    cell_id text CHECK (cell_id ~ '^[a-z0-9][a-z0-9-]{0,62}$'),
    epoch bigint NOT NULL DEFAULT 1 CHECK (epoch BETWEEN 1 AND 9007199254740991),
    mode text NOT NULL DEFAULT 'active' CHECK (mode IN ('active', 'recovering')),
    outage_started_at timestamptz,
    recovery_started_at timestamptz,
    outage_ended_at timestamptz,
    CHECK (mode = 'active' OR (
        num_nulls(cell_id, outage_started_at, recovery_started_at) = 0 AND outage_ended_at IS NULL
    )),
    CHECK (recovery_started_at >= outage_started_at),
    CHECK (outage_ended_at >= recovery_started_at)
);
INSERT INTO public.gateway_cell_ownership DEFAULT VALUES;

CREATE TABLE public.gateway_cell_events (
    id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    epoch bigint NOT NULL,
    action text NOT NULL CHECK (action IN ('initialized', 'promoted', 'activated')),
    operator_role text NOT NULL DEFAULT session_user,
    detail jsonb NOT NULL DEFAULT '{}'
);

-- Workers fill these tables from each connector's journal while the cell recovers.
CREATE TABLE public.gateway_cell_connector_scans (
    epoch bigint NOT NULL,
    binding_digest text NOT NULL,
    binding_name text NOT NULL,
    completed_at timestamptz,
    last_error text,
    PRIMARY KEY (epoch, binding_digest)
);
CREATE TABLE public.gateway_cell_connector_jobs (
    epoch bigint NOT NULL,
    binding_digest text NOT NULL,
    request_id text NOT NULL,
    model text,
    state text NOT NULL CHECK (state IN ('accepted', 'unresolved', 'not_sent')),
    created_at timestamptz,
    PRIMARY KEY (epoch, request_id, binding_digest),
    FOREIGN KEY (epoch, binding_digest) REFERENCES public.gateway_cell_connector_scans ON DELETE CASCADE
);

-- Return the oldest anchor still inside the 15-minute queue and receipt window.
-- Time between the outage and activation does not count against the window.
CREATE FUNCTION public.gateway_queue_cutoff(at_time timestamptz) RETURNS timestamptz
LANGUAGE sql STABLE SET search_path = pg_catalog, public AS $$
    SELECT CASE
        WHEN mode = 'recovering' THEN outage_started_at - interval '15 minutes'
        WHEN outage_ended_at > at_time - interval '15 minutes'
            THEN at_time - interval '15 minutes' - (outage_ended_at - outage_started_at)
        ELSE at_time - interval '15 minutes'
    END FROM public.gateway_cell_ownership WHERE singleton
$$;

-- Earlier gateways do not check cell ownership before they send work.
INSERT INTO public.gateway_schema_compatibility (migration_version, oldest_gateway_schema) VALUES (216, 216);
