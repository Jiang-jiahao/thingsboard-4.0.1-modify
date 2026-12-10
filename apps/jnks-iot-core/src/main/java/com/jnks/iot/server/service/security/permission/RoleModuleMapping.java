package com.jnks.iot.server.service.security.permission;

import com.jnks.iot.server.common.data.role.RoleAction;
import com.jnks.iot.server.common.data.role.RoleModule;

import java.util.ArrayList;
import java.util.EnumMap;
import java.util.List;
import java.util.Map;

/**
 * Resource/Operation/URL 到角色模块与操作的映射。
 */
public final class RoleModuleMapping {

    private static final Map<Resource, RoleModule> RESOURCE_TO_MODULE = new EnumMap<>(Resource.class);
    private static final Map<Operation, RoleAction> OPERATION_TO_ACTION = new EnumMap<>(Operation.class);
    private static final List<Map.Entry<String, RoleModule>> URL_PREFIXES = new ArrayList<>();

    static {
        RESOURCE_TO_MODULE.put(Resource.DEVICE, RoleModule.DEVICE);
        RESOURCE_TO_MODULE.put(Resource.RPC, RoleModule.DEVICE);
        RESOURCE_TO_MODULE.put(Resource.ASSET, RoleModule.ASSET);
        RESOURCE_TO_MODULE.put(Resource.ENTITY_VIEW, RoleModule.ENTITY_VIEW);
        RESOURCE_TO_MODULE.put(Resource.DEVICE_PROFILE, RoleModule.DEVICE_PROFILE);
        RESOURCE_TO_MODULE.put(Resource.ASSET_PROFILE, RoleModule.ASSET_PROFILE);
        RESOURCE_TO_MODULE.put(Resource.DASHBOARD, RoleModule.DASHBOARD);
        RESOURCE_TO_MODULE.put(Resource.ALARM, RoleModule.ALARM);
        RESOURCE_TO_MODULE.put(Resource.CUSTOMER, RoleModule.CUSTOMER);
        RESOURCE_TO_MODULE.put(Resource.RULE_CHAIN, RoleModule.RULE_CHAIN);
        RESOURCE_TO_MODULE.put(Resource.WIDGETS_BUNDLE, RoleModule.WIDGETS_BUNDLE);
        RESOURCE_TO_MODULE.put(Resource.WIDGET_TYPE, RoleModule.WIDGET_TYPE);
        RESOURCE_TO_MODULE.put(Resource.JNKS_IOT_RESOURCE, RoleModule.RESOURCE_LIBRARY);
        RESOURCE_TO_MODULE.put(Resource.NOTIFICATION, RoleModule.NOTIFICATION);
        RESOURCE_TO_MODULE.put(Resource.OTA_PACKAGE, RoleModule.OTA);
        RESOURCE_TO_MODULE.put(Resource.VERSION_CONTROL, RoleModule.VERSION_CONTROL);
        RESOURCE_TO_MODULE.put(Resource.USER, RoleModule.USER);
        for (Resource resource : Resource.values()) {
            RESOURCE_TO_MODULE.putIfAbsent(resource, RoleModule.SETTINGS);
        }

        OPERATION_TO_ACTION.put(Operation.READ, RoleAction.READ);
        OPERATION_TO_ACTION.put(Operation.READ_ATTRIBUTES, RoleAction.READ);
        OPERATION_TO_ACTION.put(Operation.READ_TELEMETRY, RoleAction.READ);
        OPERATION_TO_ACTION.put(Operation.READ_CREDENTIALS, RoleAction.READ);
        OPERATION_TO_ACTION.put(Operation.READ_CALCULATED_FIELD, RoleAction.READ);
        OPERATION_TO_ACTION.put(Operation.CREATE, RoleAction.CREATE);
        OPERATION_TO_ACTION.put(Operation.WRITE, RoleAction.WRITE);
        OPERATION_TO_ACTION.put(Operation.WRITE_ATTRIBUTES, RoleAction.WRITE);
        OPERATION_TO_ACTION.put(Operation.WRITE_TELEMETRY, RoleAction.WRITE);
        OPERATION_TO_ACTION.put(Operation.WRITE_CREDENTIALS, RoleAction.WRITE);
        OPERATION_TO_ACTION.put(Operation.WRITE_CALCULATED_FIELD, RoleAction.WRITE);
        OPERATION_TO_ACTION.put(Operation.ASSIGN_TO_CUSTOMER, RoleAction.WRITE);
        OPERATION_TO_ACTION.put(Operation.UNASSIGN_FROM_CUSTOMER, RoleAction.WRITE);
        OPERATION_TO_ACTION.put(Operation.ASSIGN_TO_TENANT, RoleAction.WRITE);
        OPERATION_TO_ACTION.put(Operation.CLAIM_DEVICES, RoleAction.WRITE);
        OPERATION_TO_ACTION.put(Operation.RPC_CALL, RoleAction.WRITE);
        OPERATION_TO_ACTION.put(Operation.DELETE, RoleAction.DELETE);
        OPERATION_TO_ACTION.put(Operation.ALL, RoleAction.WRITE);

        addPrefix("/api/plugins/telemetry", RoleModule.DEVICE);
        addPrefix("/api/plugins/rpc", RoleModule.DEVICE);
        addPrefix("/api/rpc", RoleModule.DEVICE);
        addPrefix("/api/rule-engine", RoleModule.RULE_CHAIN);
        addPrefix("/api/ruleChain", RoleModule.RULE_CHAIN);
        addPrefix("/api/ruleChains", RoleModule.RULE_CHAIN);
        addPrefix("/api/deviceProfile", RoleModule.DEVICE_PROFILE);
        addPrefix("/api/deviceProfiles", RoleModule.DEVICE_PROFILE);
        addPrefix("/api/protocolTemplate", RoleModule.PROTOCOL_TEMPLATE);
        addPrefix("/api/protocolTemplates", RoleModule.PROTOCOL_TEMPLATE);
        addPrefix("/api/assetProfile", RoleModule.ASSET_PROFILE);
        addPrefix("/api/assetProfiles", RoleModule.ASSET_PROFILE);
        addPrefix("/api/device", RoleModule.DEVICE);
        addPrefix("/api/devices", RoleModule.DEVICE);
        addPrefix("/api/asset", RoleModule.ASSET);
        addPrefix("/api/assets", RoleModule.ASSET);
        addPrefix("/api/entityView", RoleModule.ENTITY_VIEW);
        addPrefix("/api/entityViews", RoleModule.ENTITY_VIEW);
        addPrefix("/api/dashboard", RoleModule.DASHBOARD);
        addPrefix("/api/dashboards", RoleModule.DASHBOARD);
        addPrefix("/api/alarm", RoleModule.ALARM);
        addPrefix("/api/alarms", RoleModule.ALARM);
        addPrefix("/api/customer", RoleModule.CUSTOMER);
        addPrefix("/api/customers", RoleModule.CUSTOMER);
        addPrefix("/api/widgetsBundle", RoleModule.WIDGETS_BUNDLE);
        addPrefix("/api/widgetType", RoleModule.WIDGET_TYPE);
        addPrefix("/api/widgets", RoleModule.WIDGET_TYPE);
        addPrefix("/api/image", RoleModule.IMAGE);
        addPrefix("/api/images", RoleModule.IMAGE);
        addPrefix("/api/resource", RoleModule.RESOURCE_LIBRARY);
        addPrefix("/api/notification", RoleModule.NOTIFICATION);
        addPrefix("/api/otaPackage", RoleModule.OTA);
        addPrefix("/api/otaPackages", RoleModule.OTA);
        addPrefix("/api/entities/vc", RoleModule.VERSION_CONTROL);
        addPrefix("/api/user", RoleModule.USER);
        addPrefix("/api/users", RoleModule.USER);
        // /api/tenant/{资源} 是租户维度的列表接口，必须排在 /api/tenant 之前（按长度倒序匹配）
        addPrefix("/api/tenant/devices", RoleModule.DEVICE);
        addPrefix("/api/tenant/deviceInfos", RoleModule.DEVICE);
        addPrefix("/api/tenant/assets", RoleModule.ASSET);
        addPrefix("/api/tenant/assetInfos", RoleModule.ASSET);
        addPrefix("/api/tenant/entityViews", RoleModule.ENTITY_VIEW);
        addPrefix("/api/tenant/dashboards", RoleModule.DASHBOARD);
        addPrefix("/api/tenant/customers", RoleModule.CUSTOMER);
        addPrefix("/api/tenant/users", RoleModule.USER);
        addPrefix("/api/tenant/ruleChains", RoleModule.RULE_CHAIN);
        addPrefix("/api/tenant/deviceProfiles", RoleModule.DEVICE_PROFILE);
        addPrefix("/api/tenant/assetProfiles", RoleModule.ASSET_PROFILE);
        addPrefix("/api/tenant/alarms", RoleModule.ALARM);
        addPrefix("/api/deviceInfos", RoleModule.DEVICE);
        addPrefix("/api/assetInfos", RoleModule.ASSET);
        addPrefix("/api/tenant", RoleModule.SETTINGS);
        addPrefix("/api/admin", RoleModule.SETTINGS);
        addPrefix("/api/queues", RoleModule.SETTINGS);
        addPrefix("/api/calculatedField", RoleModule.SETTINGS);
        addPrefix("/api/audit", RoleModule.SETTINGS);
        addPrefix("/api/apiUsage", RoleModule.SETTINGS);
        addPrefix("/api/domain", RoleModule.SETTINGS);
        addPrefix("/api/oauth2", RoleModule.SETTINGS);
        addPrefix("/api/mobile", RoleModule.SETTINGS);
        addPrefix("/api/entities", RoleModule.SETTINGS);
        addPrefix("/api/entityQuery", RoleModule.SETTINGS);
        // 最长前缀优先匹配
        URL_PREFIXES.sort((a, b) -> b.getKey().length() - a.getKey().length());
    }

    private RoleModuleMapping() {
    }

    private static void addPrefix(String prefix, RoleModule module) {
        URL_PREFIXES.add(Map.entry(prefix, module));
    }

    public static RoleModule moduleOf(Resource resource) {
        return RESOURCE_TO_MODULE.get(resource);
    }

    public static RoleAction actionOf(Operation operation) {
        return OPERATION_TO_ACTION.get(operation);
    }

    /**
     * 按请求路径找模块，未识别返回 null（调用方按 fail-closed 处理写请求）。
     */
    public static RoleModule moduleOfUri(String uri) {
        for (Map.Entry<String, RoleModule> entry : URL_PREFIXES) {
            if (uri.startsWith(entry.getKey())) {
                return entry.getValue();
            }
        }
        return null;
    }

}
