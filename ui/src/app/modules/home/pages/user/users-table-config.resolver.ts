import { Injectable } from '@angular/core';

import { ActivatedRouteSnapshot, Router } from '@angular/router';
import {
  DateEntityTableColumn,
  EntityTableColumn,
  EntityTableConfig
} from '@home/models/entity/entities-table-config.models';
import { TranslateService } from '@ngx-translate/core';
import { DatePipe } from '@angular/common';
import { EntityType, entityTypeResources, entityTypeTranslations } from '@shared/models/entity-type.models';
import { User } from '@shared/models/user.model';
import { UserService } from '@core/http/user.service';
import { UserComponent } from '@modules/home/pages/user/user.component';
import { CustomerService } from '@core/http/customer.service';
import { map, mergeMap, take, tap } from 'rxjs/operators';
import { Observable, of } from 'rxjs';
import { emptyPageData } from '@shared/models/page/page-data';
import { Authority } from '@shared/models/authority.enum';
import { CustomerId } from '@shared/models/id/customer-id';
import { MatDialog } from '@angular/material/dialog';
import { EntityAction } from '@home/models/entity/entity-component.models';
import { AddUserDialogComponent, AddUserDialogData } from '@modules/home/pages/user/add-user-dialog.component';
import { AuthState } from '@core/auth/auth.models';
import { select, Store } from '@ngrx/store';
import { AppState } from '@core/core.state';
import { selectAuth } from '@core/auth/auth.selectors';
import { AuthService } from '@core/auth/auth.service';
import {
  ActivationLinkDialogComponent,
  ActivationLinkDialogData
} from '@modules/home/pages/user/activation-link-dialog.component';
import { ActionNotificationShow } from '@core/notification/notification.actions';
import { NULL_UUID } from '@shared/models/id/has-uuid';
import { TenantService } from '@app/core/http/tenant.service';
import { TenantId } from '@app/shared/models/id/tenant-id';
import { UserTabsComponent } from '@home/pages/user/user-tabs.component';
import { isDefinedAndNotNull } from '@core/utils';
import { RoleService } from '@core/http/role.service';
import { CurrentUserPermissions } from '@shared/models/role.model';
import { catchError } from 'rxjs/operators';

export interface UsersTableRouteData {
  authority: Authority;
}

@Injectable()
export class UsersTableConfigResolver  {

  // 只用于对话框与保存：当前入口的归属信息（最后一次解析为准）
  private tenantId: string;
  private customerId: string;
  private authority: Authority;
  private authUser: User;

  constructor(private store: Store<AppState>,
              private userService: UserService,
              private authService: AuthService,
              private tenantService: TenantService,
              private customerService: CustomerService,
              private translate: TranslateService,
              private datePipe: DatePipe,
              private router: Router,
              private dialog: MatDialog,
              private roleService: RoleService) {
  }

  // resolver 是单例：每次解析都构造一份全新的表格配置（抓取函数、标题、是否显示新增都在里面），
  // 绝不复用可变对象，否则"设置→用户管理"关掉的新增按钮会泄漏到"租户→管理租户管理员"。
  private buildConfig(authUser: User, authority: Authority, tenantId: string, customerId: string,
                      fetchFn: (pageLink: any) => Observable<any>, addEnabled: boolean,
                      relativeDetails: boolean): EntityTableConfig<User> {
    const config = new EntityTableConfig<User>();
    config.entityType = EntityType.USER;
    config.entityComponent = UserComponent;
    config.entityTabsComponent = UserTabsComponent;
    config.entityTranslations = entityTypeTranslations.get(EntityType.USER);
    config.entityResources = entityTypeResources.get(EntityType.USER);
    config.addEnabled = addEnabled;
    config.entitiesFetchFunction = fetchFn;

    config.columns.push(
      new DateEntityTableColumn<User>('createdTime', 'common.created-time', this.datePipe, '150px'),
      // 姓在名前：中文习惯，平台面向国内用户（原来照搬上游的 first/last 顺序）
      new EntityTableColumn<User>('lastName', 'user.last-name', '33%'),
      new EntityTableColumn<User>('firstName', 'user.first-name', '33%'),
      new EntityTableColumn<User>('email', 'user.email', '33%')
    );

    config.deleteEnabled = user => user && user.id && user.id.id !== authUser.id.id;
    config.deleteEntityTitle = user => this.translate.instant('user.delete-user-title', { userEmail: user.email });
    config.deleteEntityContent = () => this.translate.instant('user.delete-user-text');
    config.deleteEntitiesTitle = count => this.translate.instant('user.delete-users-title', {count});
    config.deleteEntitiesContent = () => this.translate.instant('user.delete-users-text');

    config.loadEntity = id => this.userService.getUser(id.id);
    config.saveEntity = user => this.saveUser(user, tenantId, customerId, authority);
    config.deleteEntity = id => this.userService.deleteUser(id.id);
    config.onEntityAction = action => this.onUserAction(action, config);
    config.addEntity = () => this.addUser(tenantId, customerId, authority);
    if (relativeDetails) {
      // 在"租户/客户 → 用户"这类子列表里，详情页就挂在当前路由下（/tenants/{id}/users/{uid}），
      // 不要走全局的 /users/{uid}——那样面包屑会跳到"设置 → 用户管理"。
      config.handleRowClick = ($event, user) => {
        this.openUser($event, user, config);
        return true;
      };
    }
    return config;
  }

  resolve(route: ActivatedRouteSnapshot): Observable<EntityTableConfig<User>> {
    const routeParams = route.params;
    return this.store.pipe(select(selectAuth), take(1), mergeMap((auth) => {
      const authUser = auth.userDetails;
      // 租户管理员要知道自己是不是"带角色的受限管理员"：受限管理员不能建租户账号
      const perms$ = authUser.authority === Authority.TENANT_ADMIN
        ? this.roleService.getCurrentUserPermissions().pipe(catchError(() => of({roleId: null} as CurrentUserPermissions)))
        : of({roleId: null} as CurrentUserPermissions);
      return perms$.pipe(mergeMap((perms) => {
      const authority = routeParams.customerId ? Authority.CUSTOMER_USER : Authority.TENANT_ADMIN;
      let tenantId: string = null;
      let customerId: string = routeParams.customerId || null;
      let addEnabled = true;
      let fetchFn: (pageLink: any) => Observable<any>;

      if (authUser.authority === Authority.SYS_ADMIN) {
        customerId = NULL_UUID;
        if (routeParams.tenantId) {
          // 从"租户 → 管理租户管理员"进来：只管全权管理员；租户管理员创建的带角色账号归租户自己管
          tenantId = routeParams.tenantId;
          fetchFn = pageLink => this.userService.getTenantAdmins(tenantId, pageLink, true);
        } else {
          // 系统管理员没有"设置→用户管理"这个范围（/api/users 对其返回 403）；详情页只需要实体本身
          fetchFn = () => of(emptyPageData<User>());
          addEnabled = false;
        }
      } else if (authority === Authority.TENANT_ADMIN) {
        customerId = NULL_UUID;
        if (routeParams.tenantId) {
          // 系统管理员查看指定租户的管理员
          tenantId = routeParams.tenantId;
          fetchFn = pageLink => this.userService.getTenantAdmins(tenantId, pageLink);
        } else {
          // 租户管理员查看本租户的普通用户（已分配角色的账号）
          tenantId = authUser.tenantId.id;
          fetchFn = pageLink => this.userService.getTenantUsersWithRole(pageLink);
        }
      } else {
        tenantId = authUser.tenantId.id;
        fetchFn = pageLink => this.userService.getCustomerUsers(customerId, pageLink);
      }

      this.tenantId = tenantId;
      this.customerId = customerId;
      this.authority = authority;
      this.authUser = authUser;

      if (authority === Authority.TENANT_ADMIN && !routeParams.customerId && !routeParams.tenantId
          && perms && perms.roleId) {
        // 带角色的受限管理员不能创建租户账号（后端同样拒绝），不给新增入口
        addEnabled = false;
      }
      const relativeDetails = !!(routeParams.tenantId || routeParams.customerId);
      const config = this.buildConfig(authUser, authority, tenantId, customerId, fetchFn, addEnabled, relativeDetails);
      this.updateActionCellDescriptors(auth, config);

      if (authority === Authority.TENANT_ADMIN) {
        if (routeParams.tenantId && tenantId) {
          return this.tenantService.getTenant(tenantId).pipe(map((parentEntity) => {
            config.tableTitle = parentEntity.title + ': ' + this.translate.instant('user.tenant-admins');
            return config;
          }));
        }
        config.tableTitle = this.translate.instant('user.users-manage');
        return of(config);
      }
      if (authority === Authority.CUSTOMER_USER && isDefinedAndNotNull(customerId)) {
        return this.customerService.getCustomer(customerId).pipe(map((parentEntity) => {
          config.tableTitle = parentEntity.title + ': ' + this.translate.instant('user.customer-users');
          return config;
        }));
      }
      config.tableTitle = this.translate.instant('user.users-manage');
      return of(config);
      }));
    }));
  }

  updateActionCellDescriptors(auth: AuthState, config: EntityTableConfig<User>) {
    config.cellActionDescriptors.splice(0);
    if (auth.userTokenAccessEnabled) {
      config.cellActionDescriptors.push(
        {
          name: this.authority === Authority.TENANT_ADMIN ?
            this.translate.instant('user.login-as-tenant-admin') :
            this.translate.instant('user.login-as-customer-user'),
          icon: 'mdi:login',
          isEnabled: () => true,
          onAction: ($event, entity) => this.loginAsUser($event, entity)
        }
      );
    }
  }

  saveUser(user: User, tenantId: string, customerId: string, authority: Authority): Observable<User> {
    user.tenantId = new TenantId(tenantId);
    user.customerId = new CustomerId(customerId);
    user.authority = authority;
    return this.userService.saveUser(user);
  }

  addUser(tenantId: string, customerId: string, authority: Authority): Observable<User> {
    return this.dialog.open<AddUserDialogComponent, AddUserDialogData,
      User>(AddUserDialogComponent, {
      disableClose: true,
      panelClass: ['jnks-iot-dialog', 'jnks-iot-fullscreen-dialog'],
      data: {
        tenantId,
        customerId,
        authority
      }
    }).afterClosed();
  }

  private openUser($event: Event, user: User, config: EntityTableConfig<User>) {
    if ($event) {
      $event.stopPropagation();
    }
    const url = this.router.createUrlTree([user.id.id], {relativeTo: config.getActivatedRoute()});
    this.router.navigateByUrl(url);
  }

  loginAsUser($event: Event, user: User) {
    if ($event) {
      $event.stopPropagation();
    }
    this.authService.loginAsUser(user.id.id).subscribe();
  }

  displayActivationLink($event: Event, user: User) {
    if ($event) {
      $event.stopPropagation();
    }
    this.userService.getActivationLinkInfo(user.id.id).subscribe(
      (activationLinkInfo) => {
        this.dialog.open<ActivationLinkDialogComponent, ActivationLinkDialogData,
          void>(ActivationLinkDialogComponent, {
          disableClose: true,
          panelClass: ['jnks-iot-dialog', 'jnks-iot-fullscreen-dialog'],
          data: {
            activationLinkInfo
          }
        });
      }
    );
  }

  resendActivation($event: Event, user: User) {
    if ($event) {
      $event.stopPropagation();
    }
    this.userService.sendActivationEmail(user.email).subscribe(() => {
      this.store.dispatch(new ActionNotificationShow(
        {
          message: this.translate.instant('user.activation-email-sent-message'),
          type: 'success'
        }));
    });
  }

  setUserCredentialsEnabled($event: Event, user: User, userCredentialsEnabled: boolean) {
    if ($event) {
      $event.stopPropagation();
    }
    this.userService.setUserCredentialsEnabled(user.id.id, userCredentialsEnabled).subscribe(() => {
      if (!user.additionalInfo) {
        user.additionalInfo = {};
      }
      user.additionalInfo.userCredentialsEnabled = userCredentialsEnabled;
      this.store.dispatch(new ActionNotificationShow(
        {
          message: this.translate.instant(userCredentialsEnabled ? 'user.enable-account-message' : 'user.disable-account-message'),
          type: 'success'
        }));
    });
  }

  onUserAction(action: EntityAction<User>, config: EntityTableConfig<User>): boolean {
    switch (action.action) {
      case 'open':
        this.openUser(action.event, action.entity, config);
        return true;
      case 'loginAsUser':
        this.loginAsUser(action.event, action.entity);
        return true;
      case 'displayActivationLink':
        this.displayActivationLink(action.event, action.entity);
        return true;
      case 'resendActivation':
        this.resendActivation(action.event, action.entity);
        return true;
      case 'disableAccount':
        this.setUserCredentialsEnabled(action.event, action.entity, false);
        return true;
      case 'enableAccount':
        this.setUserCredentialsEnabled(action.event, action.entity, true);
        return true;
    }
    return false;
  }

}
