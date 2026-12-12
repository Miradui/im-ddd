-- Idempotently create the 5 bounded-context databases for Database-per-Service isolation.
-- Executed automatically by postgres /docker-entrypoint-initdb.d/ and re-runnable via scripts/migrate.sh.

SELECT 'CREATE DATABASE im_identity OWNER im_user'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'im_identity')\gexec

SELECT 'CREATE DATABASE im_relation OWNER im_user'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'im_relation')\gexec

SELECT 'CREATE DATABASE im_group OWNER im_user'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'im_group')\gexec

SELECT 'CREATE DATABASE im_conversation OWNER im_user'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'im_conversation')\gexec

SELECT 'CREATE DATABASE im_media OWNER im_user'
WHERE NOT EXISTS (SELECT 1 FROM pg_database WHERE datname = 'im_media')\gexec
