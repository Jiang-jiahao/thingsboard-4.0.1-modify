-- 租户角色（可配置权限）功能升级脚本，可重复执行。
-- 无 Liquibase，存量库需要手工执行本文件。

CREATE TABLE IF NOT EXISTS tenant_role (
    id uuid NOT NULL CONSTRAINT tenant_role_pkey PRIMARY KEY,
    created_time bigint NOT NULL,
    tenant_id uuid,
    name varchar(255),
    description varchar,
    permissions jsonb,
    version BIGINT DEFAULT 1,
    CONSTRAINT tenant_role_unq_key UNIQUE (tenant_id, name)
);

CREATE INDEX IF NOT EXISTS idx_tenant_role_tenant_id ON tenant_role(tenant_id);

ALTER TABLE jnks_iot_user ADD COLUMN IF NOT EXISTS role_id uuid;
