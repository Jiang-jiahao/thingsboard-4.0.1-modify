package com.jnks.iot.server.controller;

import io.swagger.v3.oas.annotations.Parameter;
import io.swagger.v3.oas.annotations.media.Schema;
import lombok.RequiredArgsConstructor;
import org.springframework.security.access.prepost.PreAuthorize;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestBody;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestMethod;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.ResponseBody;
import org.springframework.web.bind.annotation.RestController;
import com.jnks.iot.server.common.data.exception.JnksIotErrorCode;
import com.jnks.iot.server.common.data.exception.JnksIotException;
import com.jnks.iot.server.common.data.id.RoleId;
import com.jnks.iot.server.common.data.page.PageData;
import com.jnks.iot.server.common.data.role.Role;
import com.jnks.iot.server.common.data.security.Authority;
import com.jnks.iot.server.config.annotations.ApiOperation;
import com.jnks.iot.server.dao.role.RoleService;
import com.jnks.iot.server.dao.user.UserService;
import com.jnks.iot.server.service.security.model.SecurityUser;
import com.jnks.iot.server.service.security.permission.RolePermissionResolver;

import java.util.HashMap;
import java.util.Map;
import java.util.UUID;

import static com.jnks.iot.server.controller.ControllerConstants.PAGE_DATA_PARAMETERS;
import static com.jnks.iot.server.controller.ControllerConstants.PAGE_NUMBER_DESCRIPTION;
import static com.jnks.iot.server.controller.ControllerConstants.PAGE_SIZE_DESCRIPTION;
import static com.jnks.iot.server.controller.ControllerConstants.SORT_ORDER_DESCRIPTION;
import static com.jnks.iot.server.controller.ControllerConstants.SORT_PROPERTY_DESCRIPTION;
import static com.jnks.iot.server.controller.ControllerConstants.TENANT_AUTHORITY_PARAGRAPH;

/**
 * 租户内角色管理。只有未分配角色的全权租户管理员可以管理角色，避免受限角色给自己提权。
 */
@RestController
@RequestMapping("/api")
@RequiredArgsConstructor
public class RoleController extends BaseController {

    private static final String PERMISSION_DENIED = "You don't have permission to perform this operation!";

    private final RoleService roleService;
    private final UserService userService;
    private final RolePermissionResolver rolePermissionResolver;

    @ApiOperation(value = "Get tenant roles (getRoles)",
            notes = "Returns a page of tenant roles. " + PAGE_DATA_PARAMETERS + TENANT_AUTHORITY_PARAGRAPH)
    @PreAuthorize("hasAuthority('TENANT_ADMIN')")
    @RequestMapping(value = "/roles", params = {"pageSize", "page"}, method = RequestMethod.GET)
    @ResponseBody
    public PageData<Role> getRoles(@Parameter(description = PAGE_SIZE_DESCRIPTION, required = true)
                                   @RequestParam int pageSize,
                                   @Parameter(description = PAGE_NUMBER_DESCRIPTION, required = true)
                                   @RequestParam int page,
                                   @Parameter(description = "Case-insensitive name filter")
                                   @RequestParam(required = false) String textSearch,
                                   @Parameter(description = SORT_PROPERTY_DESCRIPTION, schema = @Schema(allowableValues = {"createdTime", "name"}))
                                   @RequestParam(required = false) String sortProperty,
                                   @Parameter(description = SORT_ORDER_DESCRIPTION, schema = @Schema(allowableValues = {"ASC", "DESC"}))
                                   @RequestParam(required = false) String sortOrder) throws JnksIotException {
        checkFullTenantAdmin();
        return roleService.findRolesByTenantId(getTenantId(), createPageLink(pageSize, page, textSearch, sortProperty, sortOrder));
    }

    @ApiOperation(value = "Get role by id (getRoleById)", notes = TENANT_AUTHORITY_PARAGRAPH)
    @PreAuthorize("hasAuthority('TENANT_ADMIN')")
    @RequestMapping(value = "/role/{roleId}", method = RequestMethod.GET)
    @ResponseBody
    public Role getRoleById(@PathVariable UUID roleId) throws JnksIotException {
        checkFullTenantAdmin();
        Role role = roleService.findRoleById(getTenantId(), new RoleId(roleId));
        if (role == null) {
            throw new JnksIotException("Role not found!", JnksIotErrorCode.ITEM_NOT_FOUND);
        }
        return role;
    }

    @ApiOperation(value = "Save or update role (saveRole)", notes = TENANT_AUTHORITY_PARAGRAPH)
    @PreAuthorize("hasAuthority('TENANT_ADMIN')")
    @RequestMapping(value = "/role", method = RequestMethod.POST)
    @ResponseBody
    public Role saveRole(@RequestBody Role role) throws JnksIotException {
        checkFullTenantAdmin();
        if (role.getId() != null && roleService.findRoleById(getTenantId(), role.getId()) == null) {
            // 不存在或属于其它租户：统一按 404，避免被 400 掩盖
            throw new JnksIotException("Role not found!", JnksIotErrorCode.ITEM_NOT_FOUND);
        }
        role.setTenantId(getTenantId());
        return roleService.saveRole(getTenantId(), role);
    }

    @ApiOperation(value = "Delete role (deleteRole)",
            notes = "Role that is still assigned to users can't be deleted. " + TENANT_AUTHORITY_PARAGRAPH)
    @PreAuthorize("hasAuthority('TENANT_ADMIN')")
    @RequestMapping(value = "/role/{roleId}", method = RequestMethod.DELETE)
    @ResponseBody
    public void deleteRole(@PathVariable UUID roleId) throws JnksIotException {
        checkFullTenantAdmin();
        Role role = roleService.findRoleById(getTenantId(), new RoleId(roleId));
        if (role == null) {
            throw new JnksIotException("Role not found!", JnksIotErrorCode.ITEM_NOT_FOUND);
        }
        long assignedUsers = userService.countUsersByRoleId(getTenantId(), role.getId());
        if (assignedUsers > 0) {
            throw new JnksIotException("Can't delete role that is assigned to " + assignedUsers + " user(s)!",
                    JnksIotErrorCode.BAD_REQUEST_PARAMS);
        }
        roleService.deleteRole(getTenantId(), role);
    }

    @ApiOperation(value = "Get current user permissions (getCurrentUserPermissions)",
            notes = "Returns role id and permission matrix of the current user. Null role means full administrator rights.")
    @PreAuthorize("hasAnyAuthority('SYS_ADMIN', 'TENANT_ADMIN', 'CUSTOMER_USER')")
    @RequestMapping(value = "/role/current", method = RequestMethod.GET)
    @ResponseBody
    public Map<String, Object> getCurrentUserPermissions() throws JnksIotException {
        SecurityUser user = getCurrentUser();
        Role role = rolePermissionResolver.findRole(user);
        Map<String, Object> result = new HashMap<>();
        if (role == null && rolePermissionResolver.hasAssignedRole(user)) {
            // 角色已被删除（悬空 roleId）：按"无任何权限"下发，与后端 fail-closed 保持一致
            result.put("roleId", null);
            result.put("roleName", null);
            result.put("permissions", new HashMap<>());
            return result;
        }
        result.put("roleId", role != null ? role.getId().getId() : null);
        result.put("roleName", role != null ? role.getName() : null);
        result.put("permissions", role != null ? role.getPermissions() : null);
        return result;
    }

    private void checkFullTenantAdmin() throws JnksIotException {
        SecurityUser user = getCurrentUser();
        if (!Authority.TENANT_ADMIN.equals(user.getAuthority()) || rolePermissionResolver.hasAssignedRole(user)) {
            throw new JnksIotException(PERMISSION_DENIED, JnksIotErrorCode.PERMISSION_DENIED);
        }
    }

}
