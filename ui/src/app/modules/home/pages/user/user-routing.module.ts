import { NgModule } from '@angular/core';
import { RouterModule, Routes } from '@angular/router';
import { UsersTableConfigResolver } from '@modules/home/pages/user/users-table-config.resolver';

// 用户管理挂在「设置」页的标签下发（/settings/users），旧地址重定向过去；
// 详情地址必须单独写一条带 :entityId 的重定向，否则 id 会被丢掉
const routes: Routes = [
  {
    path: 'users',
    redirectTo: '/settings/users',
    pathMatch: 'full'
  },
  {
    path: 'users/:entityId',
    redirectTo: '/settings/users/:entityId',
    pathMatch: 'full'
  }
];

@NgModule({
  imports: [RouterModule.forChild(routes)],
  exports: [RouterModule],
  providers: [
    UsersTableConfigResolver
  ]
})
export class UserRoutingModule { }
