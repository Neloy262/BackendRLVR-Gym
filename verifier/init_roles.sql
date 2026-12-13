-- Initialize isolated PostgreSQL roles and default active database for BackendRLVR-Gym.

DO $$
BEGIN
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'app_user') THEN
        CREATE ROLE app_user LOGIN PASSWORD 'app_pass' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    END IF;
    IF NOT EXISTS (SELECT FROM pg_catalog.pg_roles WHERE rolname = 'app_readonly') THEN
        CREATE ROLE app_readonly LOGIN PASSWORD 'readonly_pass' NOSUPERUSER NOCREATEDB NOCREATEROLE NOINHERIT;
    END IF;
END
$$;

CREATE DATABASE env_active_db OWNER app_user;
GRANT CONNECT ON DATABASE env_active_db TO app_readonly;

\connect env_active_db

GRANT USAGE ON SCHEMA public TO app_user, app_readonly;
GRANT CREATE ON SCHEMA public TO app_user;
ALTER DEFAULT PRIVILEGES FOR ROLE app_user IN SCHEMA public
    GRANT SELECT ON TABLES TO app_readonly;
ALTER DEFAULT PRIVILEGES FOR ROLE rlvr_admin IN SCHEMA public
    GRANT SELECT ON TABLES TO app_readonly;
