package com.jnks.iot.server.service.security.permission;

import org.springframework.stereotype.Component;
import com.jnks.iot.server.common.data.User;
import com.jnks.iot.server.common.data.role.Role;
import com.jnks.iot.server.common.data.role.RoleAction;
import com.jnks.iot.server.common.data.role.RoleModule;
import com.jnks.iot.server.common.data.security.Authority;
import com.jnks.iot.server.dao.role.RoleService;
import com.jnks.iot.server.dao.user.UserService;
import com.jnks.iot.server.service.security.model.SecurityUser;

/**
 * 按用户实际分配的角色解析权限。用户没有角色时返回 null，表示沿用原 Authority 权限（全权）。
 * 角色不放进 JWT，每次从（已缓存的）用户记录里取 roleId，改动后下一次请求即生效。
 */
@Component
public class RolePermissionResolver {

    private final UserService userService;
    private final RoleService roleService;

    public RolePermissionResolver(UserService userService, RoleService roleService) {
        this.userService = userService;
        this.roleService = roleService;
    }

    public Role findRole(SecurityUser user) {
        if (user == null || !Authority.TENANT_ADMIN.equals(user.getAuthority())) {
            return null;
        }
        User dbUser = userService.findUserById(user.getTenantId(), user.getId());
        if (dbUser == null || dbUser.getRoleId() == null) {
            return null;
        }
        return roleService.findRoleById(user.getTenantId(), dbUser.getRoleId());
    }

    /**
     * 用户是否被分配了角色（不关心角色是否还存在）。悬空 roleId 也视为"已受限"，用于 fail-closed。
     */
    public boolean hasAssignedRole(SecurityUser user) {
        if (user == null || !Authority.TENANT_ADMIN.equals(user.getAuthority())) {
            return false;
        }
        User dbUser = userService.findUserById(user.getTenantId(), user.getId());
        return dbUser != null && dbUser.getRoleId() != null;
    }

    /**
     * 用户未分配角色时视为全权放行；角色已删除（悬空）时一律拒绝。
     */
    public boolean isAllowed(SecurityUser user, RoleModule module, RoleAction action) {
        if (!hasAssignedRole(user)) {
            return true;
        }
        Role role = findRole(user);
        return role != null && role.isAllowed(module, action);
    }

}
