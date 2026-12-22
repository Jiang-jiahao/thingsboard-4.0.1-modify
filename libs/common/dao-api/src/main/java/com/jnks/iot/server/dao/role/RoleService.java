package com.jnks.iot.server.dao.role;

import com.jnks.iot.server.common.data.id.RoleId;
import com.jnks.iot.server.common.data.id.TenantId;
import com.jnks.iot.server.common.data.page.PageData;
import com.jnks.iot.server.common.data.page.PageLink;
import com.jnks.iot.server.common.data.role.Role;
import com.jnks.iot.server.dao.entity.EntityDaoService;

import java.util.List;

public interface RoleService extends EntityDaoService {

    Role findRoleById(TenantId tenantId, RoleId roleId);

    Role findRoleByTenantIdAndName(TenantId tenantId, String name);

    List<Role> findRolesByTenantId(TenantId tenantId);

    PageData<Role> findRolesByTenantId(TenantId tenantId, PageLink pageLink);

    Role saveRole(TenantId tenantId, Role role);

    void deleteRole(TenantId tenantId, Role role);

    boolean roleExists(TenantId tenantId, RoleId roleId);

}
