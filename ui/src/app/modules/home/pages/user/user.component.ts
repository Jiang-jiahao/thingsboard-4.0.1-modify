import { ChangeDetectorRef, Component, Inject, Optional } from '@angular/core';
import { select, Store } from '@ngrx/store';
import { AppState } from '@core/core.state';
import { EntityComponent } from '../../components/entity/entity.component';
import { UntypedFormBuilder, UntypedFormGroup, Validators } from '@angular/forms';
import { User } from '@shared/models/user.model';
import { selectAuth } from '@core/auth/auth.selectors';
import { catchError, map, take } from 'rxjs/operators';
import { combineLatest, forkJoin, of } from 'rxjs';
import { Authority } from '@shared/models/authority.enum';
import { isDefinedAndNotNull } from '@core/utils';
import { EntityTableConfig } from '@home/models/entity/entities-table-config.models';
import { ActionNotificationShow } from '@app/core/notification/notification.actions';
import { TranslateService } from '@ngx-translate/core';
import { RoleService } from '@core/http/role.service';
import { PageLink } from '@shared/models/page/page-link';
import { CurrentUserPermissions, Role } from '@shared/models/role.model';

@Component({
  selector: 'jnks-iot-user',
  templateUrl: './user.component.html',
  styleUrls: ['./user.component.scss']
})
export class UserComponent extends EntityComponent<User> {

  authority = Authority;

  roleOptions: Role[] = [];

  // 新增用户时角色必填（由 add-user-dialog 置 true）：下拉里不再提供"无（全权管理员）"
  roleRequired = false;

  readonly compareRoles = (a: {id: string}, b: {id: string}) => (a ? a.id : null) === (b ? b.id : null);

  loginAsUserEnabled$ = combineLatest([
    this.store.pipe(select(selectAuth)),
    this.roleService.getCurrentUserPermissions().pipe(catchError(() => of({roleId: null} as CurrentUserPermissions)))
  ]).pipe(
    // 带角色的管理员不允许"登录为其他用户"（后端已返回 403，这里同步隐藏入口）
    map(([auth, permissions]) => auth.userTokenAccessEnabled && !permissions?.roleId)
  );

  // 同步取当前登录身份（ngrx store 首次发射是同步的）
  isCurrentUserSysAdmin(): boolean {
    let sysAdmin = false;
    this.store.pipe(select(selectAuth), take(1)).subscribe((auth) => {
      sysAdmin = auth?.authUser?.authority === Authority.SYS_ADMIN;
    });
    return sysAdmin;
  }

  currentUserIsSysAdmin$ = this.store.pipe(
    select(selectAuth),
    map((auth) => auth.authUser && auth.authUser.authority === Authority.SYS_ADMIN)
  );

  constructor(protected store: Store<AppState>,
              @Optional() @Inject('entity') protected entityValue: User,
              @Optional() @Inject('entitiesTableConfig') protected entitiesTableConfigValue: EntityTableConfig<User>,
              public fb: UntypedFormBuilder,
              protected cd: ChangeDetectorRef,
              protected translate: TranslateService,
              private roleService: RoleService) {
    super(store, fb, entityValue, entitiesTableConfigValue, cd);
    this.roleService.getRoles(new PageLink(100, 0), {ignoreErrors: true}).subscribe({
      next: (pageData) => this.roleOptions = pageData.data,
      error: () => this.roleOptions = []
    });
  }

  hideDelete() {
    if (this.entitiesTableConfig) {
      return !this.entitiesTableConfig.deleteEnabled(this.entity);
    } else {
      return false;
    }
  }

  isUserCredentialsEnabled(): boolean {
      return this.entity?.additionalInfo?.userCredentialsEnabled === true;
  }

  isUserActivated(): boolean {
    return this.entity?.additionalInfo?.userActivated === true;
  }

  buildForm(entity: User): UntypedFormGroup {
    return this.fb.group(
      {
        email: [entity ? entity.email : '', [Validators.required, Validators.email]],
        firstName: [entity ? entity.firstName : ''],
        lastName: [entity ? entity.lastName : ''],
        phone: [entity ? entity.phone : ''],
        roleId: [entity ? entity.roleId : null],
        additionalInfo: this.fb.group(
          {
            description: [entity && entity.additionalInfo ? entity.additionalInfo.description : ''],
            defaultDashboardId: [entity && entity.additionalInfo ? entity.additionalInfo.defaultDashboardId : null],
            defaultDashboardFullscreen: [entity && entity.additionalInfo ? entity.additionalInfo.defaultDashboardFullscreen : false],
            homeDashboardId: [entity && entity.additionalInfo ? entity.additionalInfo.homeDashboardId : null],
            homeDashboardHideToolbar: [entity && entity.additionalInfo &&
            isDefinedAndNotNull(entity.additionalInfo.homeDashboardHideToolbar) ? entity.additionalInfo.homeDashboardHideToolbar : true]
          }
        )
      }
    );
  }

  updateForm(entity: User) {
    this.entityForm.patchValue({email: entity.email});
    this.entityForm.patchValue({firstName: entity.firstName});
    this.entityForm.patchValue({lastName: entity.lastName});
    this.entityForm.patchValue({phone: entity.phone});
    this.entityForm.patchValue({roleId: entity.roleId ? entity.roleId : null});
    this.entityForm.patchValue({additionalInfo: {description: entity.additionalInfo ? entity.additionalInfo.description : ''}});
    this.entityForm.patchValue({additionalInfo:
        {defaultDashboardId: entity.additionalInfo ? entity.additionalInfo.defaultDashboardId : null}});
    this.entityForm.patchValue({additionalInfo:
        {defaultDashboardFullscreen: entity.additionalInfo ? entity.additionalInfo.defaultDashboardFullscreen : false}});
    this.entityForm.patchValue({additionalInfo:
        {homeDashboardId: entity.additionalInfo ? entity.additionalInfo.homeDashboardId : null}});
    this.entityForm.patchValue({additionalInfo:
        {homeDashboardHideToolbar: entity.additionalInfo &&
          isDefinedAndNotNull(entity.additionalInfo.homeDashboardHideToolbar) ? entity.additionalInfo.homeDashboardHideToolbar : true}});
  }

  onUserIdCopied($event) {
    this.store.dispatch(new ActionNotificationShow(
      {
        message: this.translate.instant('user.idCopiedMessage'),
        type: 'success',
        duration: 750,
        verticalPosition: 'bottom',
        horizontalPosition: 'right'
      }
    ));
  }

}
