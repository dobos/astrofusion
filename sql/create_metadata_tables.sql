BEGIN;

CREATE TABLE IF NOT EXISTS public.catalogs (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    name VARCHAR(255) NOT NULL UNIQUE,
    description TEXT,

    CHECK (length(trim(name)) > 0)
);


CREATE TABLE IF NOT EXISTS public.schemas (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    catalog_id UUID NOT NULL
        REFERENCES public.catalogs(id)
        ON DELETE CASCADE,

    name VARCHAR(255) NOT NULL,
    description TEXT,

    UNIQUE (catalog_id, name),

    CHECK (length(trim(name)) > 0)
);


CREATE TABLE IF NOT EXISTS public.tables (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),

    schema_id UUID NOT NULL
        REFERENCES public.schemas(id)
        ON DELETE CASCADE,

    name VARCHAR(255) NOT NULL,

    source_uri TEXT NOT NULL,

    provider_type VARCHAR(100) NOT NULL,
    provider_config JSONB NOT NULL DEFAULT '{}'::JSONB,

    arrow_schema BYTEA NOT NULL,

    description TEXT,

    created_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT CURRENT_TIMESTAMP,

    UNIQUE (schema_id, name),

    CHECK (length(trim(name)) > 0),
    CHECK (length(trim(source_uri)) > 0),
    CHECK (length(trim(provider_type)) > 0),
    CHECK (jsonb_typeof(provider_config) = 'object')
);


CREATE OR REPLACE FUNCTION public.update_table_timestamp()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = CURRENT_TIMESTAMP;
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;


DROP TRIGGER IF EXISTS trg_update_table_timestamp
    ON public.tables;

CREATE TRIGGER trg_update_table_timestamp
BEFORE UPDATE ON public.tables
FOR EACH ROW
EXECUTE FUNCTION public.update_table_timestamp();


COMMIT;