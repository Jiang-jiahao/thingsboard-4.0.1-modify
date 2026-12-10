package com.jnks.iot.server.dao.sql.role;

import org.springframework.data.jpa.repository.JpaRepository;
import org.springframework.stereotype.Component;
import com.jnks.iot.server.common.data.EntityType;
import com.jnks.iot.server.common.data.id.RoleId;
import com.jnks.iot.server.common.data.id.TenantId;
import com.jnks.iot.server.common.data.page.PageData;
import com.jnks.iot.server.common.data.page.PageLink;
import com.jnks.iot.server.common.data.role.Role;
import com.jnks.iot.server.dao.DaoUtil;
import com.jnks.iot.server.dao.model.sql.RoleEntity;
import com.jnks.iot.server.dao.role.RoleDao;
import com.jnks.iot.server.dao.sql.JpaAbstractDao;
import com.jnks.iot.server.dao.util.SqlDao;

import java.util.List;
import java.util.UUID;

@Component
@SqlDao
public class JpaRoleDao extends JpaAbstractDao<RoleEntity, Role> implements RoleDao {

    private final RoleRepository roleRepository;

    public JpaRoleDao(RoleRepository roleRepository) {
        this.roleRepository = roleRepository;
    }

    @Override
    protected Class<RoleEntity> getEntityClass() {
        return RoleEntity.class;
    }

    @Override
    protected JpaRepository<RoleEntity, UUID> getRepository() {
        return roleRepository;
    }

    @Override
    public Role save(TenantId tenantId, Role role) {
        return super.save(tenantId, role);
    }

    @Override
    public Role findById(TenantId tenantId, RoleId roleId) {
        Role role = DaoUtil.getData(roleRepository.findById(roleId.getId()));
        if (role == null || role.getTenantId() == null || !tenantId.equals(role.getTenantId())) {
            // 角色必须属于请求租户，避免跨租户读取
            return null;
        }
        return role;
    }

    @Override
    public Role findByTenantIdAndName(TenantId tenantId, String name) {
        return DaoUtil.getData(roleRepository.findByTenantIdAndName(tenantId.getId(), name));
    }

    @Override
    public Role findByTenantIdAndNameIgnoreCase(TenantId tenantId, String name) {
        return DaoUtil.getData(roleRepository.findByTenantIdAndNameIgnoreCase(tenantId.getId(), name));
    }

    @Override
    public List<Role> findByTenantId(TenantId tenantId) {
        return DaoUtil.convertDataList(roleRepository.findAllByTenantId(tenantId.getId()));
    }

    @Override
    public PageData<Role> findAllByTenantId(TenantId tenantId, PageLink pageLink) {
        return DaoUtil.toPageData(roleRepository.findAllByTenantId(tenantId.getId(), DaoUtil.toPageable(pageLink)));
    }

    @Override
    public Long countByTenantId(TenantId tenantId) {
        return roleRepository.countByTenantId(tenantId.getId());
    }

    @Override
    public boolean deleteById(TenantId tenantId, RoleId roleId) {
        if (findById(tenantId, roleId) == null) {
            return false;
        }
        roleRepository.deleteById(roleId.getId());
        return true;
    }

    @Override
    public EntityType getEntityType() {
        return EntityType.ROLE;
    }

}
