package com.jnks.iot.server.common.data.role;

/**
 * 角色可授权的菜单项权限单元。
 * 与左侧菜单一一对应；URL 前缀映射在后端 RoleModuleMapping，菜单映射在前端 role.model.ts。
 */
public enum RoleModule {
    ALARM,
    DASHBOARD,
    DEVICE,
    ASSET,
    ENTITY_VIEW,
    DEVICE_PROFILE,
    PROTOCOL_TEMPLATE,
    ASSET_PROFILE,
    CUSTOMER,
    RULE_CHAIN,
    OTA,
    VERSION_CONTROL,
    WIDGET_TYPE,
    WIDGETS_BUNDLE,
    IMAGE,
    RESOURCE_LIBRARY,
    NOTIFICATION,
    API_USAGE,
    AUDIT_LOG,
    OAUTH2,
    USER,
    SETTINGS
}
