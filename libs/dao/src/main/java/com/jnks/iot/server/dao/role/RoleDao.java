package com.jnks.iot.server.dao.role;

import com.jnks.iot.server.common.data.id.RoleId;
import com.jnks.iot.server.common.data.id.TenantId;
import com.jnks.iot.server.common.data.page.PageData;
import com.jnks.iot.server.common.data.page.PageLink;
import com.jnks.iot.server.common.data.role.Role;
import com.jnks.iot.server.dao.Dao;
import com.jnks.iot.server.dao.TenantEntityDao;

import java.util.List;

public interface RoleDao extends Dao<Role>, TenantEntityDao<Role> {

    Role save(TenantId tenantId, Role role);

    Role findById(TenantId tenantId, RoleId roleId);

    Role findByTenantIdAndName(TenantId tenantId, String name);

    Role findByTenantIdAndNameIgnoreCase(TenantId tenantId, String name);

    List<Role> findByTenantId(TenantId tenantId);

    PageData<Role> findAllByTenantId(TenantId tenantId, PageLink pageLink);

    Long countByTenantId(TenantId tenantId);

    boolean deleteById(TenantId tenantId, RoleId roleId);

}
