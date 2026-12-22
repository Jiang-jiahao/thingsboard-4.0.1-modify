import { BaseData } from '@shared/models/base-data';
import { EntityId } from '@shared/models/id/entity-id';

export enum RoleAction {
  READ = 'READ',
  CREATE = 'CREATE',
  WRITE = 'WRITE',
  DELETE = 'DELETE'
}

export enum RoleModule {
  ALARM = 'ALARM',
  DASHBOARD = 'DASHBOARD',
  DEVICE = 'DEVICE',
  ASSET = 'ASSET',
  ENTITY_VIEW = 'ENTITY_VIEW',
  DEVICE_PROFILE = 'DEVICE_PROFILE',
  PROTOCOL_TEMPLATE = 'PROTOCOL_TEMPLATE',
  ASSET_PROFILE = 'ASSET_PROFILE',
  CUSTOMER = 'CUSTOMER',
  RULE_CHAIN = 'RULE_CHAIN',
  OTA = 'OTA',
  VERSION_CONTROL = 'VERSION_CONTROL',
  WIDGET_TYPE = 'WIDGET_TYPE',
  WIDGETS_BUNDLE = 'WIDGETS_BUNDLE',
  IMAGE = 'IMAGE',
  RESOURCE_LIBRARY = 'RESOURCE_LIBRARY',
  NOTIFICATION = 'NOTIFICATION',
  API_USAGE = 'API_USAGE',
  AUDIT_LOG = 'AUDIT_LOG',
  OAUTH2 = 'OAUTH2',
  USER = 'USER',
  SETTINGS = 'SETTINGS'
}

export interface RoleModuleNode {
  key: string;
  module?: RoleModule;
  children?: RoleModuleNode[];
}

/** 权限树：分组行只做展示，叶子才是可授权的权限单元。 */
export const roleModuleTree: RoleModuleNode[] = [
  {key: 'ALARM', module: RoleModule.ALARM},
  {key: 'DASHBOARD', module: RoleModule.DASHBOARD},
  {
    key: 'G_ENTITIES',
    children: [
      {key: 'DEVICE', module: RoleModule.DEVICE},
      {key: 'ASSET', module: RoleModule.ASSET},
      {key: 'ENTITY_VIEW', module: RoleModule.ENTITY_VIEW}
    ]
  },
  {
    key: 'G_PROFILES',
    children: [
      {key: 'DEVICE_PROFILE', module: RoleModule.DEVICE_PROFILE},
      {key: 'PROTOCOL_TEMPLATE', module: RoleModule.PROTOCOL_TEMPLATE},
      {key: 'ASSET_PROFILE', module: RoleModule.ASSET_PROFILE}
    ]
  },
  {key: 'CUSTOMER', module: RoleModule.CUSTOMER},
  {key: 'RULE_CHAIN', module: RoleModule.RULE_CHAIN},
  {
    key: 'G_FEATURES',
    children: [
      {key: 'OTA', module: RoleModule.OTA},
      {key: 'VERSION_CONTROL', module: RoleModule.VERSION_CONTROL}
    ]
  },
  {
    key: 'G_RESOURCES',
    children: [
      {key: 'WIDGET_TYPE', module: RoleModule.WIDGET_TYPE},
      {key: 'WIDGETS_BUNDLE', module: RoleModule.WIDGETS_BUNDLE},
      {key: 'IMAGE', module: RoleModule.IMAGE},
      {key: 'RESOURCE_LIBRARY', module: RoleModule.RESOURCE_LIBRARY}
    ]
  },
  {key: 'NOTIFICATION', module: RoleModule.NOTIFICATION},
  {key: 'API_USAGE', module: RoleModule.API_USAGE},
  {key: 'AUDIT_LOG', module: RoleModule.AUDIT_LOG},
  {key: 'OAUTH2', module: RoleModule.OAUTH2},
  {
    key: 'G_SETTINGS',
    children: [
      {key: 'USER', module: RoleModule.USER},
      {key: 'SETTINGS', module: RoleModule.SETTINGS}
    ]
  }
];

export const roleActions: RoleAction[] = [
  RoleAction.READ,
  RoleAction.CREATE,
  RoleAction.WRITE,
  RoleAction.DELETE
];

export interface RolePermissions {
  [module: string]: RoleAction[];
}

export interface Role extends BaseData<EntityId> {
  tenantId?: { id: string; entityType: string };
  name: string;
  description?: string;
  permissions: RolePermissions;
  version?: number;
}

export interface CurrentUserPermissions {
  roleId: string | null;
  roleName: string | null;
  permissions: RolePermissions | null;
}
