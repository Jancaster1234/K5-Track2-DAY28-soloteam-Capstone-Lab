#!/bin/bash
# Chỉ chạy khi volume Postgres rỗng. Tạo vai trò tối thiểu quyền, 5 DB, schema nguồn, publication CDC.
# Mật khẩu lấy từ biến môi trường (không ghi vào file), truyền vào psql bằng -v.
set -euo pipefail

psql_admin() {
  psql -v ON_ERROR_STOP=1 --username "$POSTGRES_USER" \
    -v cdc_pw="$CDC_PASSWORD" -v ingest_pw="$INGEST_DB_PASSWORD" -v app_pw="$APP_DB_PASSWORD" \
    -v airflow_pw="$AIRFLOW_DB_PASSWORD" -v litellm_pw="$LITELLM_DB_PASSWORD" \
    -v langfuse_pw="$LANGFUSE_DB_PASSWORD" -v agent_pw="$AGENT_DB_PASSWORD" "$@"
}

psql_admin --dbname postgres <<'SQL'
CREATE ROLE cdc         WITH LOGIN REPLICATION PASSWORD :'cdc_pw';
CREATE ROLE ingest      WITH LOGIN PASSWORD :'ingest_pw';
CREATE ROLE agent_app   WITH LOGIN PASSWORD :'app_pw';
CREATE ROLE airflow     WITH LOGIN PASSWORD :'airflow_pw';
CREATE ROLE litellm     WITH LOGIN PASSWORD :'litellm_pw';
CREATE ROLE langfuse    WITH LOGIN PASSWORD :'langfuse_pw';
CREATE ROLE agent_state WITH LOGIN PASSWORD :'agent_pw';

CREATE DATABASE capstone;
CREATE DATABASE airflow  OWNER airflow;
CREATE DATABASE litellm  OWNER litellm;
CREATE DATABASE langfuse OWNER langfuse;
CREATE DATABASE agent    OWNER agent_state;
REVOKE ALL ON DATABASE capstone FROM PUBLIC;
GRANT CONNECT ON DATABASE capstone TO cdc, ingest, agent_app;
SQL

psql_admin --dbname capstone <<'SQL'
CREATE EXTENSION IF NOT EXISTS vector;
REVOKE CREATE ON SCHEMA public FROM PUBLIC;
CREATE SCHEMA crm;
CREATE SCHEMA erp;
CREATE SCHEMA serving;

CREATE TABLE crm.accounts (
  id            text PRIMARY KEY CHECK (id ~ '^C-[0-9]+$'),
  display_name  text NOT NULL,
  region        text NOT NULL,
  segment       text NOT NULL,
  status        text NOT NULL,
  credit_vnd    bigint NOT NULL,
  updated_at    timestamptz NOT NULL DEFAULT now()
);
-- Cố ý KHÔNG đặt CHECK cho status/segment/credit_vnd ở nguồn: hợp đồng dữ liệu (contract) trên Silver
-- là chốt chặn, để thử được "dòng vượt trần -> Gold không công bố".

CREATE TABLE erp.orders (
  id          text PRIMARY KEY CHECK (id ~ '^O-[0-9]+$'),
  account_id  text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
  amount_vnd  bigint NOT NULL,
  status      text NOT NULL,
  updated_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON erp.orders(account_id);

CREATE TABLE erp.credit_requests (
  id               text PRIMARY KEY CHECK (id ~ '^R-[0-9]+$'),
  account_id       text NOT NULL REFERENCES crm.accounts(id) ON DELETE CASCADE,
  requested_vnd    bigint NOT NULL CHECK (requested_vnd > 0),
  reason           text NOT NULL,
  status           text NOT NULL DEFAULT 'submitted' CHECK (status IN ('submitted','approved','rejected')),
  idempotency_key  text NOT NULL UNIQUE,
  created_by       text,
  approved_by      text,
  updated_at       timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX ON erp.credit_requests(account_id);

CREATE TABLE serving.account_features (
  account_id           text PRIMARY KEY,
  display_name         text NOT NULL,
  region               text NOT NULL,
  segment              text NOT NULL,
  status               text NOT NULL,
  credit_vnd           bigint NOT NULL,
  total_orders         integer NOT NULL,
  confirmed_orders     integer NOT NULL,
  confirmed_total_vnd  bigint NOT NULL,
  paid_orders          integer NOT NULL,
  open_requests        integer NOT NULL,
  open_requested_vnd   bigint NOT NULL,
  gold_version         bigint NOT NULL,
  published_at         timestamptz NOT NULL
);

-- CDC: publication cố định gồm đúng 3 bảng nguồn
CREATE PUBLICATION day28_publication FOR TABLE crm.accounts, erp.orders, erp.credit_requests;

-- Quyền tối thiểu
GRANT USAGE ON SCHEMA crm, erp TO cdc;
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests TO cdc;

-- watchdog CDC trong pipeline: được kết thúc replication connection cũ đang giữ slot (không phải superuser)
GRANT pg_signal_backend, pg_read_all_stats TO ingest;
GRANT USAGE ON SCHEMA serving TO ingest;
GRANT SELECT, INSERT, UPDATE, DELETE ON serving.account_features TO ingest;

GRANT USAGE ON SCHEMA crm, erp, serving TO agent_app;
GRANT SELECT ON crm.accounts, erp.orders, erp.credit_requests, serving.account_features TO agent_app;
GRANT INSERT ON erp.credit_requests TO agent_app;   -- chỉ INSERT, không UPDATE/DELETE
SQL

for db in airflow litellm langfuse agent; do
  owner=$db; [ "$db" = agent ] && owner=agent_state
  psql_admin --dbname "$db" -c "ALTER SCHEMA public OWNER TO ${owner};"
done
echo "day28 init: roles, databases, schemas, publication ready"
