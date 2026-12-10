package com.jnks.iot.server.service.security.permission;

import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Qualifier;
import org.springframework.stereotype.Service;
import com.jnks.iot.server.common.data.HasTenantId;
import com.jnks.iot.server.common.data.exception.JnksIotErrorCode;
import com.jnks.iot.server.common.data.exception.JnksIotException;
import com.jnks.iot.server.common.data.id.EntityId;
import com.jnks.iot.server.common.data.role.Role;
import com.jnks.iot.server.common.data.role.RoleAction;
import com.jnks.iot.server.common.data.role.RoleModule;
import com.jnks.iot.server.common.data.security.Authority;
import com.jnks.iot.server.service.security.model.SecurityUser;

import java.util.HashMap;
import java.util.Map;
import java.util.Optional;

/**
 * {@link AccessControlService} 默认实现。
 * <p>
 * 将三种 {@link Authority} 映射到对应 {@link Permissions} Bean，委托 {@link PermissionChecker} 判定。
 *
 * @see AccessControlService
 */
@Service
@Slf4j
public class DefaultAccessControlService implements AccessControlService {

    private static final String INCORRECT_TENANT_ID = "Incorrect tenantId ";
    private static final String YOU_DON_T_HAVE_PERMISSION_TO_PERFORM_THIS_OPERATION = "You don't have permission to perform this operation!";

    private final Map<Authority, Permissions> authorityPermissions = new HashMap<>();
    private final RolePermissionResolver rolePermissionResolver;

    /**
     * 按角色注册系统管理员、租户管理员、客户用户权限表。
     */
    public DefaultAccessControlService(
            @Qualifier("sysAdminPermissions") Permissions sysAdminPermissions,
            @Qualifier("tenantAdminPermissions") Permissions tenantAdminPermissions,
            @Qualifier("customerUserPermissions") Permissions customerUserPermissions,
            RolePermissionResolver rolePermissionResolver) {
        authorityPermissions.put(Authority.SYS_ADMIN, sysAdminPermissions);
        authorityPermissions.put(Authority.TENANT_ADMIN, tenantAdminPermissions);
        authorityPermissions.put(Authority.CUSTOMER_USER, customerUserPermissions);
        this.rolePermissionResolver = rolePermissionResolver;
    }

    /**
     * 校验资源级操作权限。
     */
    @Override
    public void checkPermission(SecurityUser user, Resource resource, Operation operation) throws JnksIotException {
        PermissionChecker permissionChecker = getPermissionChecker(user.getAuthority(), resource);
        if (!permissionChecker.hasPermission(user, operation)) {
            permissionDenied();
        }
        checkRolePermission(user, resource, operation);
    }

    /**
     * 校验实体级操作权限。
     */
    @Override
    @SuppressWarnings("unchecked")
    public <I extends EntityId, T extends HasTenantId> void checkPermission(SecurityUser user, Resource resource,
                                                                                            Operation operation, I entityId, T entity) throws JnksIotException {
        PermissionChecker permissionChecker = getPermissionChecker(user.getAuthority(), resource);
        if (!permissionChecker.hasPermission(user, operation, entityId, entity)) {
            permissionDenied();
        }
        checkRolePermission(user, resource, operation);
    }

    /**
     * 已分配角色时，再按角色权限矩阵收紧一次；未分配角色直接放行（保持原行为）。
     */
    private void checkRolePermission(SecurityUser user, Resource resource, Operation operation) throws JnksIotException {
        if (!rolePermissionResolver.hasAssignedRole(user)) {
            return;
        }
        Role role = rolePermissionResolver.findRole(user);
        if (role == null) {
            // 角色已被直接删除（悬空 roleId）：一律拒绝，不能回退成全权
            permissionDenied();
        }
        RoleModule module = RoleModuleMapping.moduleOf(resource);
        RoleAction action = RoleModuleMapping.actionOf(operation);
        if (module == null || action == null || action == RoleAction.READ) {
            // 读权限只用于菜单可见性，不在 API 层强制，避免壳层接口/页面数据被误伤
            return;
        }
        if (!role.isAllowed(module, action)) {
            permissionDenied();
        }
    }

    private PermissionChecker getPermissionChecker(Authority authority, Resource resource) throws JnksIotException {
        Permissions permissions = authorityPermissions.get(authority);
        if (permissions == null) {
            permissionDenied();
        }
        Optional<PermissionChecker> permissionChecker = permissions.getPermissionChecker(resource);
        if (!permissionChecker.isPresent()) {
            permissionDenied();
        }
        return permissionChecker.get();
    }

    private void permissionDenied() throws JnksIotException {
        throw new JnksIotException(YOU_DON_T_HAVE_PERMISSION_TO_PERFORM_THIS_OPERATION,
                JnksIotErrorCode.PERMISSION_DENIED);
    }

}
