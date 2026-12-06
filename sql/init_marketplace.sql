CREATE SCHEMA IF NOT EXISTS bronze;

CREATE TABLE IF NOT EXISTS bronze.api_raw (
    entidade    TEXT        NOT NULL,   -- users | products | carts
    id          INTEGER     NOT NULL,   -- id do registro na API
    payload     JSONB       NOT NULL,   -- registro como veio da API
    dag_run_id  TEXT,                   -- qual execução da DAG gravou por último
    ingerido_em TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (entidade, id)          -- permite upsert
);