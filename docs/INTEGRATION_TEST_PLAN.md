# goim-sdk-core 服务端对接测试方案

> 目标：在跨语言封装（Phase 5）之前，验证 SDK 与 goim 服务端真实链路的端到端正确性。
> 服务端仓库：`goim`（im-api / im-msggateway / im-msgtransfer / im-push / im-rpc / im-cron）

**当前进度**：✅ E0 冒烟通过（2026-10-28）→ ✅ E1 全部通过（2026-11-03，R2 闭环）→ ✅ E2 全部通过（2026-11-03，R12 完全闭环）→ ✅ E3 全部通过（2026-11-04）→ ✅ E4 全部通过（2026-11-06，R14/R15 服务端修复后回归）→ ✅ E5 全部通过（2026-11-06，修复主动断开不发 EventDisconnect、HTTP 5xx 不重试）→ ✅ E6 全部通过（2026-11-06，SQLite 重启恢复 / owner 隔离 / clearData / 内存存储）；E7 可选。风险 R1/R2/R7-R15 已闭环，详见 §4。

---

## 1. 目标与范围

| 项 | 说明 |
|---|---|
| 测试对象 | `client.NewClient` 全链路：Login → 同步 → 收发消息 → 实体同步 → 事件 → 异常恢复 |
| 对接面 | HTTP API（im-api，`/auth` `/user` `/relation` `/group` `/conversation` `/msg`）+ WS（im-msggateway，ReqIdentifier 1001/1002/1003 请求、2001-2005 推送） |
| 不在范围 | 跨语言封装（gomobile/wasm）、性能压测（列为可选附加）、服务端自身功能测试 |

**验证目标（按优先级）**
1. Login 全链路一次跑通（Token + WS 就绪即返回；SeqSync + EntitySync 后台完成）
2. 消息收发与推送事件正确投递
3. 五类实体（好友/黑名单/群组/群成员/会话）增量同步与游标推进
4. 断线重连、被踢下线、多端互踢等异常场景恢复
5. SQLite 本地存储落盘与重启恢复

---

## 2. 环境准备

### 2.1 服务端

1. 按 goim 仓库 README/Makefile 启动全部组件，记录实际地址：
   - `GOIM_API_URL`：im-api HTTP 基础地址（SDK `BaseURL`）
   - `GOIM_WS_URL`：im-msggateway WS 地址（SDK `Endpoint`，形如 `ws://host:port/ws`）
2. 记录 admin secret（`/auth/get_admin_token` 注册用户必需），环境变量 `GOIM_SECRET`
3. 确认依赖组件（MySQL/Redis/MQ 等）健康，能直接查库取证
4. 准备服务端日志实时输出（gateway 推送日志、api 请求日志）

### 2.2 SDK 侧测试基建

新建 `test/integration/` 目录，Go 集成测试形式（与单元测试隔离）：

```
test/integration/
├── main_test.go        # TestMain：环境变量解析 + 环境自检（E0 前置校验）
├── helper_test.go      # 公共基建：newTestClient / waitEvent / assertSQLite / 事件收集器
├── e0_smoke_test.go    # E0 冒烟
├── e1_auth_test.go     # E1 认证与连接
├── e2_msg_test.go      # E2 消息链路
├── e3_push_test.go     # E3 推送事件
├── e4_sync_test.go     # E4 实体同步
├── e5_reconnect_test.go# E5 异常与重连
├── e6_storage_test.go  # E6 存储与多账号
└── e8_upload_test.go   # E8 第三方存储上传（FileUploader → RustFS）
```

**执行方式**：

```bash
# 不使用 build tag（保证 IDE/gopls 可索引），靠环境变量注入 + requireEnv 自动 Skip 隔离
# 需显式指定服务端地址（BaseURL 需包含 /api/v1 前缀，SDK 在其上直接拼接业务路径）
go test ./test/integration/... -v -count=1
```

**环境变量约定**：

| 变量 | 含义 | 缺省行为 |
|---|---|---|
| `GOIM_API_URL` | im-api 地址 | 缺失则 Skip（本地单测不受影响） |
| `GOIM_WS_URL` | 网关 WS 地址 | 同上 |
| `GOIM_SECRET` | admin secret | 同上 |
| `GOIM_RUSTFS_URL` | RustFS/S3 对象存储地址（E8 仅用于日志标注目标存储） | 可选，不影响用例 |
| `GOIM_LOG_LEVEL` | SDK 日志级别 | `debug` |

**公共基建（helper_test.go）**：

- `newTestClient(t, userID)`：构造 `ClientConfig{BaseURL, Endpoint, Logging: debug console, SessionDataPath: t.TempDir() 下 SQLite}`，注册 `OnConnect/OnDisconnect/OnNewMessage/OnForceLogout/...` 到事件收集器
- `waitEvent(t, collector, eventType, timeout)`：带超时等待指定事件，超时 Fatal 并 dump 已收事件
- 双客户端 fixture：A/B 两个 Client 实例互发（集成测试至少需要 2 个连接，群聊场景 3 个）

### 2.3 账号与数据

| 资源 | 数量 | 用途 |
|---|---|---|
| 用户 | 3 个（u1/u2/u3） | 单聊互发、群聊、互踢 |
| 群 | 1-2 个 | 群聊、群成员同步、群事件 |
| 平台 ID | 2 个平台 | 多端登录/互踢（同账号不同 platformID） |

每次测试运行使用带时间戳的账号前缀（如 `it_20261027_u1`），避免历史数据干扰；或测试开始前 `Logout(clearData=true)`。

---

## 3. 测试用例

### E0 冒烟（必须最先通过，全部后续用例的前置）

| # | 用例 | 步骤 | 预期 |
|---|---|---|---|
| E0.1 | HTTP 连通 + GetAdminToken | `Auth().GetAdminToken(secret, "imAdmin")` | 返回 token；响应 `code=0` |
| E0.2 | 用户注册 | 用 admin token 调 `User().Register(u1/u2/u3)` | 成功；服务端库可查到用户 |
| E0.3 | GetUserToken | `Login` 内部触发 | token 写入 TokenStore，`EventLoginSuccess`（AuthMgr 层） |
| E0.4 | WS 连接 | `Connect(ctx)` | `Status()==Connected`，`OnConnecting`→`OnConnect` 事件顺序正确 |
| E0.5 | Login 全链路 | `Login(ctx, u1, platformID)` | `EventLoginSuccess`（Token+WS 就绪即发，**不等同步**）；随后后台 `EventSyncStart` → `EventSyncFinish`（SyncState: Syncing→Synced），SeqSync + EntitySync 无报错；SDK debug 日志无 error/warn |

> ⚠️ E0.1/E0.2 大概率率先暴露 §4 风险 R1（HTTP token 注入选路），先修复再继续。

> ✅ **E0 已完成（2026-10-28）**：4 个集成用例全绿 —— `TestE0_AdminToken`（E0.1）、`TestE0_RegisterUsers`（E0.2）、`TestE0_LoginFullFlow`（E0.3-E0.5，含五类实体同步全链路）、`TestE0_LoginFailedWrongAdmin`（E1.2 前置，错误凭证路径）。
> E0 阶段累计暴露并修复 5 项对接问题：R1（token 选路）、R7（admin bootstrap）、R8/R9（服务端鉴权语义）、R10（proto 字段名 10 处 + 响应包装）；另外补齐 deviceID 自动生成持久化、sdkVersion 注入、`Close()` 句柄释放。

### E1 认证与连接

| # | 用例 | 步骤 | 预期 |
|---|---|---|---|
| E1.1 | 错误 secret | GetAdminToken 传错 secret | 返回 `NoPermissionError`；服务端已恢复 secret 校验（常量时间比较），E1.2 错误 AdminUserID 与错误 secret 均可触发登录失败 |
| E1.2 | 错误管理员凭证登录（原"未注册用户登录"） | Login + 不在服务端管理员列表的 AdminUserID | `EventLoginFailed`，错误信息可读。**实测发现**：R8（get_user_token 不校验用户注册态）、R9（GetAdminToken 不校验 secret，仅校验 userID 是否管理员） |
| E1.3 | 重复 Login | 已登录状态下再次 Login | 状态一致，不产生脏游标；同步已解耦进后台，重复 Login 取消上一轮后台同步（syncGen 递增）并重新拉起，旧轮 goroutine 结束不发事件 |
| E1.4 | 未登录直接 Connect | 不 Login，直接 Connect（DefaultPlatformID 兜底） | WS 握手行为符合服务端约定（明确接受/拒绝即可，记录结论） |
| E1.5 | Token 过期 | 服务端配置超短有效期（如 60s）→ 等 90s → 发 HTTP 请求 | 触发 401 类错误码 → SDK 刷新/重试路径；最终成功或给出明确错误 |
| E1.6 | Logout | `Logout(false)` / `Logout(true)` | 断连 + `EventDisconnect`；在途后台同步被取消（SyncState→None，不发 EventSyncFinish/Failed）；clearData=true 后 SQLite 该 owner 数据清空 |
| E1.7 | 登录与同步解耦 | `Login` 返回后立即查 `SyncState()`，再等 `EventSyncFinish` | 登录返回时同步尚未完成（`SyncState()==Syncing`，大首拉场景可观测）；事件序列 `EventLoginSuccess` → `EventSyncStart` → `EventSyncFinish`；完成后 `SyncState()==Synced`，SDK 日志无 error |

> **登录与同步解耦后的预期行为（2026-10-31 起，凡涉及登录/同步的用例均按此语义执行）**：
>
> 1. `Login` / `LoginWithToken` 在 Token + WS 就绪后**立即返回**并发 `EventLoginSuccess`，不等数据同步；同步耗时不再拉长登录。
> 2. 数据同步（SeqSync gap 拉取 + 五类实体增量）在后台 goroutine 执行，事件序列：`EventSyncStart` → `EventSyncFinish`（成功）或 `EventSyncFailed`（失败，Payload 为 error）。
> 3. 同步状态经 `SyncState()` 查询：`None`（未登录/已登出/被踢）→ `Syncing` → `Synced` / `Failed`；登录返回时必为 `Syncing`。
> 4. 同步失败**不影响登录成功**——不再伪装成 `EventLoginFailed`；由下轮重连或通知触发的同步自动重试（游标幂等，只补未完成部分）。
> 5. 断言「本地数据已就绪」的用例（E4.x 首拉、E4.6 全量回退、E5.2 补齐、E6.1/E6.3）须等 `EventSyncFinish`（或轮询 `SyncState()==Synced`），**不得**只等 `EventLoginSuccess`。
> 6. 重连后的 resync 走同一后台同步：新一轮启动会取消上一轮在途同步（旧轮结束不发事件）；重复 Login 同理。
> 7. 同步期间 `EventNewMsg` 等实时事件照常到达（推送入库与 gap 拉取同路径幂等；连续推送会推进游标，缺口留给补拉）；UI 全量刷新以 `EventSyncFinish` 为信号。

### E2 消息链路（核心）

| # | 用例 | 步骤 | 预期 |
|---|---|---|---|
| E2.1 | 单聊发送（WS 1003） | A Login 后 `Msg().SendMsg` → B 在线 | A 收到 `SendMsgResp{ServerMsgID, ClientMsgID, SendTime}` + `EventMsgSent`；B 触发 `OnNewMessage`，payload 字段逐项比对（sendID/recvID/content/clientMsgID） |
| E2.2 | 群聊发送 | A 发群消息，B/C 在线 | B、C 均收到，recvGroupID 正确 |
| E2.3 | 离线消息 + SeqSync 补齐 | B 登出 → A 发 10 条 → B 登录 | B 登录流程内 SeqSync 完成，`OnNewMessage`/本地库补齐 10 条，maxSeqs 游标与服务端一致 |
| E2.4 | NewestSeq（1001） | 登录后比对 SDK 存储游标与服务端 | maxSeqs/minSeqs 一致 |
| E2.5 | PullMsgBySeq（1002） | 指定 seq 范围/分页/order 拉取 | 返回条数与范围一致，`IsEnd`/`EndSeq` 正确 |
| E2.6 | 历史消息落库 | 收发 N 条后查 SQLite | 消息与 seq 完整、可按会话查询 |
| E2.7 | 消息持久化参数 | 验证服务端在线/离线推送均可达 | 在线走 gateway 推送，离线登录后走 sync，两条路径都拿到同一 clientMsgID |
| E2.8 | 推送消息落库与游标推进（2001 实时持久化） | B 在线且 `maxSeqs[bConv]` 已由 gap 拉取建立为 N，A 发 1 条消息（seq=N+1） | B 收到 `OnNewMessage` 后查 B 的 SQLite：消息已存在（clientMsgID 匹配、内容一致）；且 `maxSeqs` 推进到 N+1。若推送 seq 越过本地游标（缺口），游标必须**不**前进，由补拉补齐 |

> 📝 **E2 执行状态（2026-11-02 编写，✅ 2026-11-03 全部通过）**：6 个测试函数覆盖 E2.1-E2.8 —— `TestE2_SingleChatSend`（E2.1 ✅）、`TestE2_GroupChatSend`（E2.2 ✅）、`TestE2_OfflineSeqSync`（E2.3/E2.4/E2.5 ✅）、`TestE2_HistoryLocalStorage`（E2.6 ✅）、`TestE2_PersistenceBothPaths`（E2.7 ✅ 严格版，write-through 回归哨兵）、`TestE2_PushPersistCursorAdvance`（E2.8 ✅，2026-11-30 起断言改为「连续推进、缺口不推进」）。
> 实现说明：① E2.6-E2.8 经 `newTestClientWithStorage` 以 `ClientConfig.Storage` 注入 SQLite（SDK 与断言共用同一连接，避免双连接文件锁），直接断言本地落库；② E2.6/E2.8 依赖 `handleMessagePush` 先 `persistPushMsg` 再发布 `EventNewMsg` 的时序——收到事件即落库完成；③ E2.8 游标基线由「预热消息发给未登录的 B → B 首登 gap 拉取」建立，保证基线来自同步引擎而非推送。
> 对接结论：④ 服务端 C2C 会话 ID 命名规则为 `si_<userA>_<userB>`；⑤ sender 也会收到 2001 推送回显（发送端同样走 persistPushMsg 落库）；服务端方案 A（write-through）上线后 **1003 ack 即提交信号**，回显信号退役——E2.7 已改为 ack 后首轮严格断言；⑥ 推送到达顺序不保证（实测 seq6 先于 seq5 到达）——测试基建 `msgBox.recv` 已改为非目标消息暂存复用，不得丢弃；⑦ 多客户端联调时用 `newTestClient(t, "A"/"B")` 标签日志区分归属。

### E3 推送事件（WS 2001 系统通知分流）

| # | 用例 | 触发方 | 预期事件（接收方断言） |
|---|---|---|---|
| E3.1 | 普通消息推送 | A 发消息 | B `EventNewMsg` |
| E3.2 | 撤回（2101） | A `Msg().RevokeMsg` | B `OnMessageRevoked(clientMsgID)`；且 B 的 SQLite 中该 seq 消息 Status=MsgStatusRevoked（SDK 先应用缓存再发布事件） |
| E3.3 | 已读（2200） | B `Msg().MarkConversationAsRead` | A `EventMarkAsRead`，seq 正确；且 A 的 SQLite 中对应消息 IsRead=true（seqs 列表与 HasReadSeq 兜底两种形态均验证） |
| E3.4 | 删除（2102） | `DeleteMsgs` | `EventDeleteMsgs`；且接收方 SQLite 中该 seq 消息已删除 |
| E3.5 | 好友事件（1201-1210） | A 加 B 好友 / 同意 / 备注 / 删除 | B 对应 Friend 事件（EventFriendApplication / EventFriendAdded / EventFriendInfoChanged / EventFriendDeleted） |
| E3.6 | 群事件（1501-1515） | 建群 / 邀请 / 踢人 / 退群 / 禁言 / 解散 | 各 Group 事件 payload 中群 ID 与成员正确 |
| E3.7 | 用户资料变更（1303） | A 更新资料 | 已订阅方 `EventUserInfoUpdated` |
| E3.8 | 在线状态订阅（2005） | B `User().SubscribeUsersStatus(u1)` → u1 上/下线 | `EventUserStatusChange`（2004 后台状态同法验证） |
| E3.9 | 未映射 contentType | 人为构造未知通知（或记录服务端既有类型） | SDK warn 日志 `unmapped contentType`，不 panic |
| E3.10 | 实体类通知触发增量同步 | A 加好友 / 建群（产生 1201-1210/1501-1515 通知） | B **不重连**，约 500ms 去抖后 B 的 SQLite friend/group 缓存自动更新（通知 Detail 仅含 ID 列表，SDK 须自行拉取增量补全实体）；与登录同步互斥不冲突 |

> 📝 **E3 首跑实测（2026-11-03）**：E3.1 通过；E3.2 暴露并修复 **SDK 缺陷**——服务端把通知消息归属到 `n_<userA>_<userB>` 通知会话（通知本身也会经 persistPushMsg 落库为 n_ 会话消息），而 SDK 的 2101/2102/2200 缓存应用误用了信封归属 `mm.ConversationID`，导致撤回/删除/已读未作用到 `si_` 原会话（事件照常发布、tips 内的 conversationID 正确）。已修复：优先用 tips 携带的 `conversationID`（`notificationConvID`，缺失回退信封）。通知会话隔离的去留已记录为 R13（决策：暂不改服务端，接受 best-effort）。
> ✅ **E3 全部通过（2026-11-04，commit 2342ffe）**：5 个测试函数覆盖 E3.1-E3.10 —— `TestE3_MsgOpsNotificationAndCache`（E3.1-E3.4）、`TestE3_FriendNotifications`（E3.5）、`TestE3_GroupAndUserNotifications`（E3.6/E3.7/E3.9）、`TestE3_OnlineStatusAndUnknownType`（E3.8/E3.9）、`TestE3_NotificationTriggersEntitySync`（E3.10）。配套修复：`dispatchNotification` 全部 decodeTip 到 pbsdk.*Tips 类型化 payload；model/events 对齐服务端 protobuf。

### E4 五类实体增量同步（EntitySync）

每类实体走「登录后台首拉 → 对端操作产生增量 → 重连/重登增量补齐」三步。
（登录首拉为后台同步：断言前须等 `EventSyncFinish` 或 `SyncState()==Synced`，见 E1 节说明）

| # | 实体 | 对端操作 | 断言 |
|---|---|---|---|
| E4.1 | 好友 | A 加 B、同意 | B 登录后 SQLite friend 表有记录；A 侧再加好友后增量 insert；删除好友 → delete 应用 |
| E4.2 | 黑名单 | A 拉黑/移除 | blacks 增量同步；full=true 时清表重拉 |
| E4.3 | 群组 | A 建群 / 邀请 B / 转让 / 解散 | joinGroups 增量 insert/update/delete |
| E4.4 | 群成员 | 邀请/踢人/退群 | groupMembers 按 groupID 增量；成员列表与实际一致 |
| E4.5 | 会话 | 收发消息 / 置顶 / 已读 | conversations 增量 + 排序正确（`GetSortedConversationList` 比对） |
| E4.6 | full=true 全量回退 | `Logout(true)` 清游标 → 重登 | 触发 full 拉取 + IDHash 校验分支，数据最终一致 |
| E4.7 | 游标推进 | 任意增量后查 Storage | `GetVersion` 返回的 versionID/version 与服务端响应一致且单调递增 |

> 📝 **E4 执行状态（2026-11-05 首跑 4/7 → ✅ 2026-11-06 全部通过）**：7 个测试函数 —— `TestE4_FriendIncrementalSync`（E4.1 ✅）、`TestE4_BlackIncrementalSync`（E4.2 ✅）、`TestE4_GroupIncrementalSync`（E4.3 ✅）、`TestE4_GroupMemberIncrementalSync`（E4.4 ✅）、`TestE4_ConversationIncrementalSync`（E4.5 ✅）、`TestE4_FullResyncAfterClearData`（E4.6 ✅）、`TestE4_CursorMonotonicAndServerConsistent`（E4.7 ✅）。首跑暴露服务端缺陷 R14/R15，服务端修复部署后（2026-11-06）E4.2/E4.3/E4.4 回归通过。
> 实现说明：① 断言目标为本地 SQLite 缓存（`newTestClientWithStorage` 注入句柄直查）；② 通知触发的定向同步有 ~500ms 去抖（`triggerEntitySync`），事件到达 ≠ 缓存已更新，缓存断言统一 `require.Eventually` 收敛；③ 1205 FriendDeleted 不触发自动同步（`dispatchNotification` 未挂 trigger），好友删除断言走 `Logout(false)` 重登游标增量补齐（三步法第三步）；④ 服务端协议实测：**游标在头部（无新增变更日志）时增量接口返回 full=true + 全量快照**（`len(Logs)==0 → fullResp`，SDK 走 IDHash 校验相等则空转），E4.7 的「与服务端一致」断言按此校准；⑤ E4.5 置顶改为**用户态** `SetConversation`（`POST /conversation/set_conversation`，服务端 `requireSelfOrAdmin`）；该接口是完整 upsert，用例先 `GetConversations` 取回当前会话再改 `isPinned`，避免未传字段被清零（2026-11-11 R16 闭环后切换，并已回归通过）；⑥ 每次运行独立账号 + 独立群，互不干扰。

### E5 异常与重连

| # | 用例 | 步骤 | 预期 |
|---|---|---|---|
| E5.1 | 服务端主动断连 | gateway 侧 kill 连接（或重启 msggateway） | SDK 自动重连 → `EventReconnect` → 触发后台 resync（`EventSyncStart`→`EventSyncFinish`，SyncState: Syncing→Synced；gap 拉取 + 五类增量） |
| E5.2 | 断连期间消息补齐 | 断 A 连接 → B 发 5 条 → A 重连 | 等待 `EventSyncFinish` 后断言：5 条全部补齐 |
| E5.3 | 多端互踢 | u1 在 platformID=1 在线 → 同账号 platformID=2 登录 | 旧端收到 `OnForceLogout` + 断连（2002/2003），在途后台同步被取消（SyncState→None，不发 EventSyncFinish/Failed）；新端正常 |
| E5.4 | 心跳保活 | 连接静置 3 分钟不做任何操作 | 30s ping 周期维持，连接不断（pong 续期 deadline 生效） |
| E5.5 | 网络中断恢复 | 断网 30s → 恢复 | 重连成功，无 goroutine 泄漏（`Status()` 流转 Disconnected→Connecting→Connected） |
| E5.6 | 重连期间请求 | 重连窗口内调 `SendMsg` | 返回 notConnected 类明确错误，不挂死（SendRequestAndWait 被唤醒） |
| E5.7 | 服务端 5xx | im-api 瞬时不可用（可停 api 组件数秒） | HTTP 层重试 3 次（指数退避），最终错误信息含 operationID |

> 📝 **E5 执行状态（✅ 2026-11-06 全部通过）**：7 个测试函数 —— `TestE5_ServerKillAutoReconnectResync`（E5.1 ✅）、`TestE5_OfflineWindowBackfill`（E5.2 ✅）、`TestE5_MultiDeviceKick`（E5.3 ✅）、`TestE5_HeartbeatKeepAlive`（E5.4 ✅ 3min 静置）、`TestE5_NetworkBreakRecovery`（E5.5 ✅ 30s 断网）、`TestE5_SendDuringReconnectWindow`（E5.6 ✅）、`TestE5_HTTPRetryOn5xx`（E5.7 ✅）。
> 实现说明：① 断连/断网模拟用**本地 TCP 代理**（`wsProxy`：Endpoint 指向代理，`killCurrent` 掐断现连=服务端 kill，`setStall` 黑洞新拨号=断网窗口），无需操作服务端组件即可确定性构造异常，代理对 WS 帧与心跳完全透明；② E5.7 用本地 httptest 存根验证 5xx 重试（含「4xx 不重试」R11 回归哨兵），连接拒绝路径（BaseURL 指向不可达端口）等价 im-api 宕机；③ E5.3 适配部署策略（见 R17）：allow_multi + 每平台 3 连接上限，同平台第 4 连接触发服务端踢最旧连接。
> 首跑暴露并修复 **2 项 SDK 缺陷**：⑴ **主动断开不发 OnDisconnected**（`transport/ws.go` Disconnect 先置 Disconnected，`actorsExited` 误判为主动路径跳过事件派发）——被踢/Logout 路径订阅方观察不到 `EventDisconnect`，已修：从 Connected 主动断开时补派发（置位前取样防双重派发）；⑵ **HTTP 层 5xx 不重试**（仅网络层错误重试）——服务端瞬时故障（重启/过载/网关 502）直接失败，已修：5xx 纳入重试（指数退避 3 次），4xx 保持立即失败，最终错误统一携带 `operationID`（E5.7 原预期「错误信息含 operationID」此前并不成立）。

### E6 存储与多账号

| # | 用例 | 步骤 | 预期 |
|---|---|---|---|
| E6.1 | SQLite 重启恢复 | 收发消息 → 销毁 Client → 新建同路径 Client → Login | 等 `EventSyncFinish` 后断言：游标保留，登录走增量（对比首登日志确认未全量重拉），消息完整 |
| E6.2 | 多账号 owner 隔离 | 同一 DB 路径先后登录 u1、u2 | 数据按 owner 隔离，互不污染；u1/u2 同 C2C 会话同 seq 的消息共存（消息唯一索引含 owner_user_id，C2C 会话 ID 双方一致、seq 服务端共享） |
| E6.3 | clearData 全量重同步 | `Logout(true)` → 重登 | 等 `EventSyncFinish` 后断言：本地清空后走 full 同步，数据最终一致 |
| E6.4 | 内存存储模式 | `ClientConfig` 不配 Storage/SessionDataPath | 功能可用，重启数据丢失（行为符合文档） |

> 📝 **E6 执行状态（✅ 2026-11-06 全部通过）**：4 个测试函数 —— `TestE6_SQLiteRestartRecovery`（E6.1 ✅ 游标保留走增量、消息 seq 连续）、`TestE6_MultiAccountOwnerIsolation`（E6.2 ✅ 同一 DB 两账号 owner 隔离，u2 看不到 u1 数据）、`TestE6_ClearDataFullResync`（E6.3 ✅ Logout(true) 清 owner 数据后重登 full 回退，数据最终一致）、`TestE6_MemoryStorageMode`（E6.4 ✅ 不配 Storage/SessionDataPath 走默认内存，功能可用、重启数据丢失）。
> 实现说明：① E6.1 通过 SessionDataPath + 临时 SQLite 文件跨 Client 生命周期复用，Close() 释放句柄后重开同路径安全（临时 SQLite 文件在 TempDir，整个 Test 结束前 GC）；② E6.2 预先打开一个 SQLiteStorage 句柄注入给两个 Client（避免两次 Open 同文件的文件锁冲突），Logut(false) 保留 owner 数据让后续账号共存；③ Storage 三级优先级（Storage 注入 > SessionDataPath SQLite > 默认内存）经 E6.1/E6.4 两条路径分别验证。

### E7 稳定性（可选，对接通过后执行）

| # | 用例 | 说明 |
|---|---|---|
| E7.1 | 长稳收发 | 双端持续互发 1 小时（含心跳周期），无断连、无内存持续增长、无事件丢失 |
| E7.2 | 并发发送 | 10 goroutine × 100 条并发 SendMsg，全部 ack 且对端全部收到、seq 连续 |
| E7.3 | 重连风暴 | 循环 kill gateway 连接 50 次，重连均恢复且数据最终一致 |

### E8 第三方存储上传（FileUploader → RustFS）

不依赖 WS，只依赖 im-api HTTP（admin bootstrap → 注册测试用户 → user token）与对象存储。`FileUploader.Upload` 组合 `ThirdMgr` 完成「初始化签名 → 字节直传 RustFS → Complete 合并」，字节不经过 im-api。

| # | 用例 | 步骤 | 预期 |
|---|---|---|---|
| E8.1 | FormData 小文件直传 | 2KB 数据走默认路径 `FileUploader().Upload` | 走 FormData；`CompleteFormData` 返回对象 URL；下载字节与上传一致 |
| E8.2 | Multipart 大文件分片 | 9MB 数据、`PartSize=5MB`（2 片）、`Concurrency=3` | `PartLimit`/`PartSize` 可用；UploadID、各分片 ETag 齐全；进度累计到 100%；合并后字节一致 |
| E8.3 | 断点续传 | 第 1 片完成后取消 → 用返回的 `ResumeState` 续传 | 首次返回 `context.Canceled` + ResumeState（UploadID + 已完成分片）；续传不再 Initiate，仅补签/补传缺失分片；Complete 带上历史分片；最终字节一致 |
| E8.4 | Abort 上传会话 | `InitiateMultipartUpload` 后直接 `Abort` | 返回成功，服务端清理未完成的分片上传 |

> 📝 **E8 执行状态（✅ 2026-11-10 已执行）**：4 个测试函数 —— `TestE8_UploaderFormDataSmallFile`（E8.1 ✅ 全链路通过）、`TestE8_UploaderMultipartLargeFile`（E8.2）、`TestE8_UploaderMultipartResume`（E8.3）、`TestE8_UploaderAbortMultipart`（E8.4），共用同一 fixture。真实环境：im-api `192.168.241.128:18880/api/v1` + RustFS `192.168.241.128:9000`（bucket `goim-files`）。
> 首跑暴露并修复 **1 项 SDK 缺陷**：FormData 直传把 `InitiateFormDataResp.File`（对象 key）当作 multipart 文件字段名，`CreateFormFile(initResp.File, opts.Name)` → RustFS 400；S3 预签名 POST 规定文件字段名必须为 `file` 且为最后一个字段，已改为 `CreateFormFile("file", opts.Name)`，并给非 2xx 分支补打响应体便于定位。
> 验证说明：① `Complete` 返回裸对象 URL，私有桶匿名 GET 返回 403 属正常（S3 对不存在对象同样 403，不泄露存在性），校验回退 `Third().AccessURL` 预签名下载并比对字节；② `access_url` 偶发 500 空 body 已确认为**服务端缺陷并修复**（2026-11-11），用例保留不存在对象探测以区分「端点整体故障」与「对象未入库」；③ 预签名 URL 有有效期，业务侧应只持久化对象 key，展示/下载时重新签发，不可把 URL 落库长期复用。

---

## 4. 已知对接风险点（代码走查，测试时重点关注）

| # | 风险 | 位置 | 影响 | 建议动作 |
|---|---|---|---|---|
| R1 | ~~**HTTP token 注入选路失效**~~ **已修复并经 E0 验证**：`HTTPClient` 新增 `CurrentUserSetter`，Login 后注入当前 `(userID, platformID)`，token 按 `key(userID, platformID)` 精确选路；Logout 清除 | `transport/http.go` Get 注入处 vs `transport/auth.go` key() | ~~P0~~ 已闭环 | ✅ `TestE0_RegisterUsers`/`TestE0_LoginFullFlow` 回归通过 |
| R2 | ~~HTTP token 过期重试逻辑~~ **E1 实测后真正修复**：原实现 `tokenRefreshed` 置位后空转重试（不刷新）；且只识别 1501/1504，服务端短 TTL 场景实际返回 1507（token 记录不存在，Redis TTL 先于 JWT exp）→ 直接失败。现：`model.IsTokenRefreshable` 覆盖 1501/1502/1503/1504/1507（1506 被踢不可刷新），Post/Get 收到认证错误 → `TokenStore.Refresh(当前用户)` 真正取新 token → 重试一次；刷新闭包未配置或失败 → 立即返回原错误不空转 | `transport/http.go` Post/Get、`model/error.go`、单测 `http_refresh_test.go` | 已闭环 | ✅ E1.5 短 TTL 回归通过（2026-11-03），刷新/重试链路真实生效 |
| R3 | ~~WS 认证参数字段名比对~~ **已验证**：E0.4/E0.5 握手成功且全链路稳定，query 字段名（`userID/token/platformID/deviceID/sendResponse/isBackground/compression/sdkType/sdkVersion`）与服务端网关一致；`deviceID` 已补自动生成 + SQLite 持久化，`sdkVersion` 从 `version/VERSION` 注入 | `transport/ws.go` encodeQuery | 已闭环 | ✅ E0.4 握手日志核对（`deviceID=<uuid>`、`sdkVersion=1.0.0`） |
| R4 | ~~compression 默认不一致风险~~ **已验证**：`compression=none` 与服务端一致，同步链路 JSON 解析无乱码 | `transport/encoder` `compressor` | 已闭环 | ✅ E0.5 五类实体同步解析正常 |
| R5 | `handleMessagePush` 只按 `MsgData` 信封解析，通知走 `ContentType >= 1000` 分流；服务端若有信封外推送形态（如 2004/2005 直接推送 tips）需要核实 | `client/client_impl.go` handleMessagePush | 推送事件丢失 | E3.8 用真实服务端验证 |
| R6 | 事件订阅 channel 满时静默丢弃（与 eventbus 策略一致），测试断言必须先起订阅者再触发操作 | `client/client_impl.go` Subscribe | 测试假阳性/漏收 | helper 统一在操作前订阅，并留足 buffer |
| R7 | ~~**Login 需要 admin bootstrap**~~ **已实现双模式并经 E0 验证**：`ClientConfig.AdminSecret`（受信环境自动 bootstrap：GetAdminToken → 挂载 → GetUserToken）+ `LoginWithToken`（终端模式，宿主下发）+ `TokenProvider`（终端模式过期续期回调，见 docs/DEVELOPMENT.md §5.3） | `im-api/middlewares/auth.go`、`im-rpc/auth/logic/get_user_token.go` | ~~P0~~ 已闭环 | ✅ `TestE0_LoginFullFlow` bootstrap 全链路回归通过 |
| R8 | **`get_user_token` 不校验用户存在性**：未注册用户也能获取 token 并完成 WS 连接（E0 实测），"未注册登录失败"场景不成立；SDK 层登录成功与否不构成注册校验手段 | E0 实测（TestE0_LoginFailedUnregistered 日志） | 低：业务侧需自行保证先注册后登录 | 已确认服务端行为；E1.2 改为错误凭证场景 |
| R9 | ~~`get_admin_token` 不校验 secret~~ **已修复**：服务端恢复 secret 校验（`subtle.ConstantTimeCompare` 常量时间比较 + 管理员列表双重校验）。遗留建议：① 启动时校验 AdminSecret 非空且 >= 16 字符（空 secret 与空请求 `ConstantTimeCompare` 返回 1）；② secret 错误与非管理员错误对外统一返回 `NoPermissionError`，避免差异成为 secret 猜测的 oracle | 服务端 `get_admin_token.go` 代码评审 | 中：已消除；两点建议落地后闭环 | E0/E1 用例两种失败路径均可用；部署后回归 |
| R10 | **HTTP 请求字段名/响应包装必须与服务端 proto 一致**：服务端字段名不统一（`fromUserID`/`ownerUserID`/`userID` 混用），且所有列表响应均为包装对象（`conversations`/`usersInfo`/`groupInfos` 等）而非裸数组，SDK 发错名字段会被静默忽略并报 "xxx is required" | E0 实测 + `pkg/protocol/**/*.pb.go` 比对 | 同步链路各接口逐一踩坑；跨语言封装后更难排查 | ✅ 已全量核对并修复：3 处请求字段名 + 10 处响应包装解析；后续新增接口须先查 pb.go 字段名与 Resp 结构再写 tag |
| R11 | **404 假成功（已修复，保留防护）**：SDK 曾对非 200 响应仍按 `{code,msg,data}` 解析 → `code=0` 零值 + 空 data → **"假成功"**（如 get_user_token 404 后返回空 token 仍存入 TokenStore，表现为"登录成功但 token 未保存"）。前缀约定：**`ClientConfig.BaseURL` 需包含 `/api/v1`**（如 `http://host:port/api/v1`），HTTPClient 直接在其上拼接业务路径，不做二次拼接 | E1 阶段用 httptest 复现（`TestAcquireUserTokenStoresToken`） | **P1**：token/任意接口静默空结果，排查困难 | ✅ 已修复：非 200 状态码直接返回 SDKError（含 URL + body 片段），杜绝假成功；token 存取链路有确定性单测守护 |
| R12 | **发送链路异步持久化窗口（最终一致，E2.7 实测）**：1003 send ack 返回时消息可能尚未在服务端可查（transfer/rpc 管道异步落库），紧随其后的登录同步 gap 拉取拿不到刚发的消息；SDK 无法从 NewestSeq 感知滞后——服务端游标本身同样滞后，且无通知可订阅。发送方/对端立即查询、发送后立即重登均会踩中 | E2.7 实测（发完立即重登漏消息，等待后恢复） | 中：影响「发送后立即查询/同步」场景；跨语言封装后宿主应用更易踩中 | 测试侧 ✅：E2.7 已按方案 A 严格化（2026-11-03）——**1003 ack（SendMsg 返回）即提交信号**，B 重登 + EventSyncFinish 后首轮断言离线消息全部在库，缺即 Fatal（服务端若退回异步管道立刻红）；旧的事件驱动回显等待与 `waitOfflineSyncConverged` 收敛轮询退役（helper 保留供 E4/E6 离线场景复用）。SDK 侧 ✅：批内缺口补拉（`SeqSyncEngine.fillHole`，2026-11-03）——拉取批 seq 在 `[batchStart, last]` 内不连续（方案 A 仍保留的 D4 并发同步落库乱序毫秒级窗口）时游标停在缺口前落盘，缺口区间有界重试 3×200ms；补齐后推进游标，**耗尽仍缺视为永久缺失跳过并 Warnf**（对齐服务端「补拉连续 N 次为空视为已删」约定），补拉请求失败则游标留缺口前待下轮幂等重拉；`pkg/sync` 单测三场景守护：瞬时空洞补齐（`TestSeqSync_HoleRetryFill`）/ 永久空洞耗尽跳过（`TestSeqSync_HoleSkippedAfterRetries`）/ 补拉失败游标不越过（`TestSeqSync_HoleRetryError`），集成层不做确定性构造（需并发发送恰好撞上同步窗口）。服务端 ✅：write-through 已上线（2026-11-03，goim `docs/msg-send-sync-commit.md`）——seq 分配+落库+建会话+游标推进全部前移至 ack 前、推送后置，R12 主窗口消除；E2.7 严格版回归通过（2026-11-03）→ **完全闭环** |
| R13 | **通知会话隔离的架构决策（E3 首跑实测）**：服务端把系统通知（ContentType>=1000）归属到 `n_<userA>_<userB>` 独立通知会话，与业务消息的 `si_` 会话隔离——通知有自己的 seq 序列，不占用/推进业务会话游标，聊天流天然不被通知污染，通知可整体独立清理。代价：**通知失去同步可靠性**——`n_` 会话不在 SeqSync 游标体系内，通知的唯一到达路径是实时推送，推送丢失（离线期间/断线瞬间）则撤回/已读/删除永远不会补齐（对比 OpenIM：通知归属原会话、占 seq 随 gap 拉取补齐，免费获得 SeqSync 可靠性） | E3.2 实测（撤回通知 persist 到 `n_` 会话，暴露 SDK 缓存应用打错会话）；若切换原会话归属，服务端仅需改 `SendNotification` 信封归属，SDK **零改动**（`notificationConvID` 双来源一致后等价） | 中：离线期间的撤回/已读/删除不可达；多端已读一致性受影响 | **决策（2026-11-04）：暂不改动服务端，接受通知 best-effort 语义**。SDK 侧：① ✅ 会话列表/同步入口已过滤 `n_` 前缀（`ConvMgr` 的 GetAllConversations/GetSortedConversationList（剔除+总数修正）/GetIncrementalConversations（Insert/Update 过滤，versionID 游标不受影响），显式点名查询不拦截；单测 `conversation_impl_test.go` 四例守护）；② E3.8 及多端场景验证离线通知丢失的实际影响面。若产品后续要求通知必达（撤回确定性/多端已读一致），重新评估切换原会话归属 |
| R14 | **服务端 `RemoveBlack` 存在性检查参数写反（E4.2 首跑暴露）**：`relation_logic.go` 用 `IsBlack(blackUserID, ownerUserID)`（查「对方是否拉黑我」）判断本人黑名单记录是否存在 → 拉黑后永远无法移除（BlackNotFound）。AddBlack 处的同形调用是「是否被对方拉黑」语义（正确），RemoveBlack 系复制粘贴笔误 | E4.2 实测（add_black 成功且增量可见，remove_black 报 black record does not exist） | 中：黑名单移除功能不可用 | ✅ 已修复（goim 仓库，`IsBlack(ownerUserID, blackUserID)` + 错误日志参数序修正）；服务端已重新部署，E4.2 回归通过（2026-11-06）→ **完全闭环** |
| R15 | **群成员/群实体变更不推进存量成员版本日志（E4.3/E4.4 首跑暴露）**：邀请/踢人/退群只推进受影响者的 `JoinGroupDID`（insert/delete），转让连 JoinGroupDID 都不推——存量成员的 joinGroups 增量永远无变化（头部探测走 full=true + IDHash 相等空转），其本地缓存的群信息（owner/memberCount）与成员列表**双双永久过期**。根因：协议不变量「实体集变化必推进 owner 的 DID 日志」在存量成员维度被遗漏 | E4.3 实测（转让后三端缓存 owner 不更新）、E4.4 实测（邀请后存量成员成员列表无 u3）；被邀请者/被踢者的 insert/delete 路径正常 | 高：群侧增量同步对存量成员形同虚设，成员列表越用越旧 | ✅ 已修复（goim 仓库：邀请/踢人/退群/转让四处补 `IncrVersionLogBatchDIDs(存量成员, groupID, Update)`；SDK 侧链路（joinGroups update → UpsertGroups + SyncGroupMembers 增量）已验证就绪）；服务端已重新部署，E4.3/E4.4 回归通过（2026-11-06）→ **完全闭环** |
| R16 | ~~**用户态会话设置无 HTTP 可达路径（E4.5 首跑暴露）**~~ **已修复**：`set_conversations`（批量）requireAdmin；用户态单会话 `set_conversation` RPC 已实现但 im-api 未注册路由 → SDK/终端用户的置顶、免打扰等操作无可达接口。服务端已于 2026-11-11 补 `POST /conversation/set_conversation`（`requireSelfOrAdmin` + 1300 通知）；SDK 新增 `ConvMgr.SetConversation(ctx, ownerUserID, *model.Conversation)`，E4.5 已切换为用户态调用 | E4.5 实测（普通用户调 set_conversations 返回 insufficient permission） | 中：会话设置功能终端不可用 | ✅ 已修复：服务端补路由；SDK 封装 + 单测通过，E4.5 切换用户态并回归通过（2026-11-11）（**注意该接口为完整 upsert，未传字段会被清零，调用方需先取回会话再改目标字段**） |
| R17 | **服务端登录策略为 allow_multi（E5.3 首跑暴露）**：部署配置 `LoginStrategy: allow_multi`（每用户 10 连接、每平台 3 连接）→ **跨平台登录不互踢**（多端共存），与计划 E5.3 预设的「同账号跨平台登录踢旧端」语义不符；互踢语义仅 `single`/`replace`/`replace_same_platform` 策略下存在 | E5.3 首跑实测（platform 2 登录后 platform 1 旧端 10s 内无任何踢下线事件；conn_manager.go checkAllowMultiLoginAsync 仅在超限时踢最旧） | 低：属产品策略选择而非缺陷；SDK 侧被踢路径（2002 → ForceLogout + Disconnect + SyncState→None + 不自动重连）已验证完备 | 现状：E5.3 适配为「同平台连接超限（第 4 连接）触发踢最旧连接」，SDK 被测路径不变。若产品要求单端互踢，改 auth.yaml `LoginStrategy: replace` 并重启 auth + msggateway 后，用例可切回跨平台互踢形式 |
| R18 | ~~**FormData 直传文件字段名错误（E8.1 首跑暴露）**~~ **已修复**：客户端把 `InitiateFormDataResp.File`（对象 key）当作 multipart 文件字段名，RustFS 返回 400；S3 预签名 POST 要求文件字段名必须为 `file` 且位于最后一个字段。另注：私有桶对 `Complete` 返回的裸 URL 匿名 GET 返回 403 属正常，读需经 `AccessURL` 预签名；`access_url` 偶发 500 已确认为服务端缺陷并修复（2026-11-11） | `pkg/manager/file_uploader_impl.go` FormData 分支 | 中：小文件（图片/语音等）全部上传失败 | ✅ 已修复为 `CreateFormFile("file", opts.Name)` 并补打非 2xx 响应体；E8.1 回归通过（2026-11-10） |

---

## 5. 观测与取证手段

| 层 | 手段 |
|---|---|
| SDK | `Logging: &logger.Config{Level: debug, Format: console}` 全量日志；必要时 `OutputPaths` 写文件留档 |
| 服务端 | im-api 访问日志（operationID 贯穿）、msggateway 连接/推送日志 |
| 数据库 | 直查服务端 DB：用户、消息 seq、会话版本号、好友/群组版本号，与 SDK SQLite（`SessionDataPath`）比对 |
| WS 抓包 | 需要时用 wsdump/代理抓 gateway 原始帧，核对 ReqIdentifier 与编解码 |

---

## 6. 通过标准与交付物

**通过标准**
1. E0-E6、E8 全部用例通过（E3.9、E7 允许标注跳过/可选）
2. 无 P0/P1 级缺陷遗留；P2 级缺陷有记录和结论
3. §4 风险逐条有验证结论（修复或确认不适用）

**交付物**
1. `test/integration/` 可重复执行的集成测试代码
2. 缺陷记录表（编号 / 用例 / 现象 / 根因 / 修复 / 回归结果）→ 见 [INTEGRATION_CONCLUSIONS.md](./INTEGRATION_CONCLUSIONS.md) §2
3. 服务端对接结论备忘（接口路径、字段名、错误码、推送形态差异）→ 见 [INTEGRATION_CONCLUSIONS.md](./INTEGRATION_CONCLUSIONS.md) §3

**缺陷记录表模板**

| 编号 | 发现用例 | 现象 | 根因 | 修复 | 回归 |
|---|---|---|---|---|---|
| BUG-001 | E0.1 | ... | ... | ... | ✅/❌ |

---

## 7. 执行顺序

```
① 环境搭建 + 测试基建（test/integration 骨架 + helper）  ✅ 已完成
② E0 冒烟（含 R1/R7 修复回归）                          ✅ 已完成（2026-10-28）
③ E1 → E2 → E3 → E4（核心功能，双客户端为主）           ✅ 已完成（2026-11-06 E4 全绿；R14/R15 已闭环，R16 于 2026-11-11 服务端补路由 + SDK 封装，E4.5 用户态回归通过）
④ E5 异常场景（需要操作服务端组件）                     ✅ 已完成（2026-11-06，本地 TCP 代理构造异常，无需服务端操作；修复 2 项 SDK 缺陷）
⑤ E6 存储（依赖 E2/E4 数据）                             ✅ 已完成（2026-11-06 4/4 全绿）
⑥ E8 第三方存储上传（FileUploader → RustFS）              ✅ 已完成（2026-11-10，修复 FormData 字段名缺陷）
⑦ E7 稳定性（可选）                                       可选
⑧ 缺陷回归 + 对接结论备忘整理                              ✅ 已完成（2026-11-11，见 docs/INTEGRATION_CONCLUSIONS.md；回归修复 E5 空环境 panic）
```
