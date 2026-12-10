package com.jnks.iot.server.common.data.role;

import com.fasterxml.jackson.annotation.JsonIgnore;
import lombok.EqualsAndHashCode;
import lombok.Getter;
import lombok.Setter;
import lombok.ToString;
import com.jnks.iot.server.common.data.BaseData;
import com.jnks.iot.server.common.data.HasName;
import com.jnks.iot.server.common.data.HasTenantId;
import com.jnks.iot.server.common.data.HasVersion;
import com.jnks.iot.server.common.data.id.RoleId;
import com.jnks.iot.server.common.data.id.TenantId;

import java.util.Collections;
import java.util.EnumMap;
import java.util.EnumSet;
import java.util.Map;
import java.util.Set;

/**
 * 租户内可配置角色。未分配给用户的角色不影响任何行为；用户未带角色时沿用原 Authority 权限。
 */
@ToString
@EqualsAndHashCode(callSuper = true)
@Getter
@Setter
public class Role extends BaseData<RoleId> implements HasName, HasTenantId, HasVersion {

    private static final long serialVersionUID = 1L;

    private TenantId tenantId;
    private String name;
    private String description;
    private Map<RoleModule, Set<RoleAction>> permissions;
    private Long version;

    public Role() {
        super();
    }

    public Role(RoleId id) {
        super(id);
    }

    public Role(Role role) {
        super(role);
        this.tenantId = role.getTenantId();
        this.name = role.getName();
        this.description = role.getDescription();
        this.permissions = role.getPermissions();
        this.version = role.getVersion();
    }

    @JsonIgnore
    public boolean isAllowed(RoleModule module, RoleAction action) {
        if (permissions == null) {
            return false;
        }
        Set<RoleAction> actions = permissions.get(module);
        return actions != null && actions.contains(action);
    }

    @JsonIgnore
    public Set<RoleAction> getModuleActions(RoleModule module) {
        if (permissions == null) {
            return Collections.emptySet();
        }
        return permissions.getOrDefault(module, Collections.emptySet());
    }

    public static Map<RoleModule, Set<RoleAction>> emptyPermissions() {
        Map<RoleModule, Set<RoleAction>> result = new EnumMap<>(RoleModule.class);
        for (RoleModule module : RoleModule.values()) {
            result.put(module, EnumSet.noneOf(RoleAction.class));
        }
        return result;
    }

}
