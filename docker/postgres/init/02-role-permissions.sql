-- 租户角色功能所需结构（幂等）。
-- 官方 4.0.1 dump 生成于该功能之前，容器首次初始化时按文件名顺序在本文件补执行。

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
