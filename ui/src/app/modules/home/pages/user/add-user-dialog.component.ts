import { Component, Inject, OnInit, ViewChild } from '@angular/core';
import { MAT_DIALOG_DATA, MatDialog, MatDialogRef } from '@angular/material/dialog';
import { Store } from '@ngrx/store';
import { AppState } from '@core/core.state';
import { UntypedFormGroup, Validators } from '@angular/forms';
import { UserComponent } from '@modules/home/pages/user/user.component';
import { Authority } from '@shared/models/authority.enum';
import { ActivationLinkInfo, ActivationMethod, activationMethodTranslations, User } from '@shared/models/user.model';
import { CustomerId } from '@shared/models/id/customer-id';
import { UserService } from '@core/http/user.service';
import { Observable } from 'rxjs';
import {
  ActivationLinkDialogComponent,
  ActivationLinkDialogData
} from '@modules/home/pages/user/activation-link-dialog.component';
import { TenantId } from '@app/shared/models/id/tenant-id';
import { DialogComponent } from '@shared/components/dialog.component';
import { Router } from '@angular/router';

export interface AddUserDialogData {
  tenantId: string;
  customerId: string;
  authority: Authority;
}

@Component({
  selector: 'jnks-iot-add-user-dialog',
  templateUrl: './add-user-dialog.component.html',
  styleUrls: ['./add-user-dialog.component.scss']
})
export class AddUserDialogComponent extends DialogComponent<AddUserDialogComponent, User> implements OnInit {

  detailsForm: UntypedFormGroup;
  user: User;

  activationMethods = Object.keys(ActivationMethod);
  activationMethodEnum = ActivationMethod;

  activationMethodTranslations = activationMethodTranslations;

  activationMethod = ActivationMethod.DISPLAY_ACTIVATION_LINK;

  @ViewChild(UserComponent, {static: true}) userComponent: UserComponent;

  constructor(protected store: Store<AppState>,
              protected router: Router,
              @Inject(MAT_DIALOG_DATA) public data: AddUserDialogData,
              public dialogRef: MatDialogRef<AddUserDialogComponent, User>,
              private userService: UserService,
              private dialog: MatDialog) {
    super(store, router, dialogRef);
  }

  ngOnInit(): void {
    this.user = {} as User;
    // 先设置 authority，否则表单里的「角色」下拉（仅对租户管理员显示）不会渲染
    this.user.authority = this.data.authority;
    this.userComponent.isEdit = true;
    this.userComponent.entity = this.user;
    this.detailsForm = this.userComponent.entityForm;
    // 只有"租户管理员"自己创建租户账号时才必须选角色（与后端规则一致）；
    // 系统管理员创建全权管理员时角色字段是隐藏的，不能再给它加必填，否则表单永远不合法。
    if (this.data.authority === Authority.TENANT_ADMIN && !this.userComponent.isCurrentUserSysAdmin()) {
      // 租户管理员创建的用户必须是"普通用户"（带角色），否则会造出同级全权管理员
      this.userComponent.roleRequired = true;
      const roleControl = this.detailsForm.get('roleId');
      roleControl.setValidators([Validators.required]);
      roleControl.updateValueAndValidity();
    }
  }

  cancel(): void {
    this.dialogRef.close(null);
  }

  add(): void {
    if (!this.detailsForm.valid) {
      this.detailsForm.markAllAsTouched();
      return;
    }
    this.user = {...this.user, ...this.userComponent.entityForm.value};
    this.user.authority = this.data.authority;
    this.user.tenantId = new TenantId(this.data.tenantId);
    this.user.customerId = new CustomerId(this.data.customerId);
    const sendActivationEmail = this.activationMethod === ActivationMethod.SEND_ACTIVATION_MAIL;
    this.userService.saveUser(this.user, sendActivationEmail).subscribe(
      (user) => {
        if (this.activationMethod === ActivationMethod.DISPLAY_ACTIVATION_LINK) {
          this.userService.getActivationLinkInfo(user.id.id).subscribe(
            (activationLink) => {
              this.displayActivationLink(activationLink).subscribe(
                () => {
                  this.dialogRef.close(user);
                }
              );
            }
          );
        } else {
          this.dialogRef.close(user);
        }
      }
    );
  }

  displayActivationLink(activationLinkInfo: ActivationLinkInfo): Observable<void> {
    return this.dialog.open<ActivationLinkDialogComponent, ActivationLinkDialogData,
      void>(ActivationLinkDialogComponent, {
      disableClose: true,
      panelClass: ['jnks-iot-dialog', 'jnks-iot-fullscreen-dialog'],
      data: {
        activationLinkInfo
      }
    }).afterClosed();
  }
}
