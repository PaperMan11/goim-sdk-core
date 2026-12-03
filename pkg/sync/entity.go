package sync

import (
	"context"
	"fmt"

	"github.com/PaperMan11/goim-sdk-core/pkg/events"
	"github.com/PaperMan11/goim-sdk-core/pkg/logger"
	"github.com/PaperMan11/goim-sdk-core/pkg/model"
	"github.com/PaperMan11/goim-sdk-core/pkg/storage"
	"github.com/PaperMan11/goim-sdk-core/pkg/utils/eventbus"
	"github.com/PaperMan11/goim-sdk-core/pkg/utils/hash"
	"github.com/PaperMan11/goim-sdk-core/pkg/utils/timex"
)

// 全量拉取分页大小
const fullPageSize = 500

// EntityKind 实体同步类型（通知驱动的定向增量同步用）
type EntityKind uint8

const (
	KindFriend       EntityKind = iota + 1 // 好友
	KindBlack                              // 黑名单
	KindGroup                              // 群（含变更群的成员增量与游标补偿）
	KindConversation                       // 会话
)

// RelSource 好友/黑名单同步最小依赖（manager.RelMgr 子集）
type RelSource interface {
	GetIncrementalFriends(ctx context.Context, userID, versionID string, version uint64) (*model.IncrementalFriends, error)
	GetIncrementalBlacks(ctx context.Context, userID, versionID string, version uint64) (*model.IncrementalBlacks, error)
	GetFullFriendUserIDs(ctx context.Context, userID string, idHash uint64) (*model.FullFriendIDs, error)
	GetFriendList(ctx context.Context, userID string, pagination *model.RequestPagination) (total int32, friends []*model.FriendInfo, err error)
	GetBlackList(ctx context.Context, userID string, pagination *model.RequestPagination) (total int32, blacks []*model.BlackInfo, err error)
}

// GroupSource 群/群成员同步最小依赖（manager.GroupMgr 子集）
type GroupSource interface {
	GetIncrementalJoinGroups(ctx context.Context, userID, versionID string, version uint64) (*model.IncrementalGroups, error)
	GetIncrementalGroupMembers(ctx context.Context, groupID, versionID string, version uint64) (*model.IncrementalMembers, error)
	GetFullGroupMemberUserIDs(ctx context.Context, groupID string, idHash uint64) (*model.FullMemberIDs, error)
	GetFullJoinGroupIDs(ctx context.Context, userID string, idHash uint64) (*model.FullGroupIDs, error)
	GetJoinedGroupList(ctx context.Context, userID string, pagination *model.RequestPagination) (total int32, groups []*model.GroupInfo, err error)
	GetGroupMemberList(ctx context.Context, pagination *model.RequestPagination, groupID string, filter int32, keyword string) (total uint32, members []*model.GroupMemberFullInfo, err error)
}

// ConvSource 会话同步最小依赖（manager.ConvMgr 子集）
type ConvSource interface {
	GetIncrementalConversations(ctx context.Context, userID string, versionID string, version uint64) (*model.IncrementalConversations, error)
	GetFullConversationIDs(ctx context.Context, userID string, idHash uint64) (*model.FullConversationIDs, error)
	GetAllConversations(ctx context.Context, ownerUserID string) ([]*model.Conversation, error)
}

// EntitySyncEngine 五类实体同步引擎
//
// 同步顺序：好友 → 黑名单 → 群（含成员）→ 会话。
// 五类实体的增量应用与全量回退流程结构一致，公共骨架收敛为 runIncSync /
// runFullSync 模板，实体差异（接口、事件、载荷、附加步骤）由 spec 闭包声明。
type EntitySyncEngine struct {
	rel    RelSource
	group  GroupSource
	conv   ConvSource
	stor   storage.Storage
	owner  string
	bus    *eventbus.EventBus
	logger logger.Logger
}

// NewEntitySyncEngine 构造实体同步引擎
func NewEntitySyncEngine(rel RelSource, group GroupSource, conv ConvSource, stor storage.Storage, owner string, bus *eventbus.EventBus, l logger.Logger) *EntitySyncEngine {
	return &EntitySyncEngine{rel: rel, group: group, conv: conv, stor: stor, owner: owner, bus: bus, logger: l}
}

// SyncAll 顺序同步全部实体，返回第一个错误（已完成的实体游标已落盘，重试时增量）
func (e *EntitySyncEngine) SyncAll(ctx context.Context) error {
	if err := e.SyncFriends(ctx); err != nil {
		return fmt.Errorf("sync friends: %w", err)
	}
	if err := e.SyncBlacks(ctx); err != nil {
		return fmt.Errorf("sync blacks: %w", err)
	}
	if err := e.SyncGroups(ctx); err != nil {
		return fmt.Errorf("sync groups: %w", err)
	}
	if err := e.SyncConversations(ctx); err != nil {
		return fmt.Errorf("sync conversations: %w", err)
	}
	return nil
}

// SyncKinds 按类型定向增量同步（通知驱动）
//
// 仅拉取指定类型的增量，kinds 自动去重，执行顺序固定（好友 → 黑名单 → 群 →
// 会话，与 SyncAll 一致）；窗口内未变更的类型不发请求。
// 群类型等价 SyncGroups（含变更群成员同步与游标补偿）。
func (e *EntitySyncEngine) SyncKinds(ctx context.Context, kinds ...EntityKind) error {
	want := make(map[EntityKind]struct{}, len(kinds))
	for _, k := range kinds {
		want[k] = struct{}{}
	}
	if _, ok := want[KindFriend]; ok {
		if err := e.SyncFriends(ctx); err != nil {
			return fmt.Errorf("sync friends: %w", err)
		}
	}
	if _, ok := want[KindBlack]; ok {
		if err := e.SyncBlacks(ctx); err != nil {
			return fmt.Errorf("sync blacks: %w", err)
		}
	}
	if _, ok := want[KindGroup]; ok {
		if err := e.SyncGroups(ctx); err != nil {
			return fmt.Errorf("sync groups: %w", err)
		}
	}
	if _, ok := want[KindConversation]; ok {
		if err := e.SyncConversations(ctx); err != nil {
			return fmt.Errorf("sync conversations: %w", err)
		}
	}
	return nil
}

func (e *EntitySyncEngine) publish(et events.EventType, payload interface{}) {
	if e.bus == nil {
		return
	}
	e.bus.Publish(et, events.Event{
		Type:      et,
		Payload:   payload,
		Timestamp: timex.UnixMilli(),
	})
}

// === 同步流程模板 ===
//
// 包级泛型函数（Go 方法不能自带类型参数，engine 作为参数传入）。

// incMeta 增量响应公共元信息（五类 Incremental* 共有 cursor + full 字段）
type incMeta struct {
	versionID string
	version   uint64
	full      bool
	payload   interface{} // 同步完成事件载荷
}

// fullMeta 全量校验响应元信息（Full*IDs 响应共有 cursor + equal 字段）
type fullMeta struct {
	versionID string
	version   uint64
	equal     bool
}

// incChanges 增量变更集（值切片已转指针切片，可直接落库）
type incChanges[ITEM any] struct {
	insert []*ITEM
	update []*ITEM
	del    []string
}

// incSyncSpec 增量同步差异点
type incSyncSpec[ITEM any] struct {
	key   string           // storage 游标 key
	event events.EventType // 同步完成事件

	// fetchInc 拉取增量并解析变更（full 标记与事件载荷由 incMeta 上报）
	fetchInc func(ctx context.Context, vID string, ver uint64) (incMeta, incChanges[ITEM], error)
	upsert   func(owner string, items []*ITEM) error
	del      func(owner string, ids []string) error
	// afterSync 变更落库、游标写回后的附加步骤（群：逐群拉成员增量）；
	// 返回错误则中断同步、不发事件
	afterSync func(ctx context.Context, ch incChanges[ITEM]) error
}

// fullSyncSpec 全量回退差异点
type fullSyncSpec[ITEM any] struct {
	key   string
	event events.EventType

	// listLocalIDs 本地已缓存实体 ID（用于 IDHash 校验与清表）
	listLocalIDs func() ([]string, error)
	// verify 服务端 IDHash 校验；nil = 无校验接口（黑名单：沿用增量响应游标直接重拉）
	verify func(ctx context.Context, localHash uint64) (fullMeta, error)
	clear  func(localIDs []string) error
	// fetchAll 全量拉取（分页/整取差异封装在闭包内），仅收集不落库：
	// 拉取失败时本地旧数据与游标均不受影响，下次同步重新走全量流程
	fetchAll func(ctx context.Context) ([]*ITEM, error)
	upsert   func(owner string, items []*ITEM) error
	// afterFull 换表完成后的附加步骤（群：逐群拉成员），返回错误则不发实体事件
	afterFull func(ctx context.Context) error
}

// runIncSync 增量同步模板
//
// GetVersion → fetchInc → [full → runFullSync] → apply(insert/update/delete) →
// afterSync → SetVersion → publish（commit-last：附加步骤失败则游标不推进，下次重拉重试）
func runIncSync[ITEM any](e *EntitySyncEngine, ctx context.Context, s incSyncSpec[ITEM], f fullSyncSpec[ITEM]) error {
	vID, ver, err := e.stor.GetVersion(e.owner, s.key)
	if err != nil {
		e.logger.Errorf("runIncSync get version: %v", err)
		return err
	}
	meta, ch, err := s.fetchInc(ctx, vID, ver)
	if err != nil {
		return err
	}
	if meta.full {
		return runFullSync(e, ctx, f, meta)
	}
	if err := s.upsert(e.owner, ch.insert); err != nil {
		e.logger.Errorf("runIncSync upsert insert: %v", err)
		return err
	}
	if err := s.upsert(e.owner, ch.update); err != nil {
		e.logger.Errorf("runIncSync upsert update: %v", err)
		return err
	}
	if err := s.del(e.owner, ch.del); err != nil {
		e.logger.Errorf("runIncSync del: %v", err)
		return err
	}
	if s.afterSync != nil {
		if err := s.afterSync(ctx, ch); err != nil {
			e.logger.Errorf("runIncSync afterSync: %v", err)
			return err
		}
	}
	// 游标最后落盘（commit-last）：附加步骤（群成员同步）失败时游标不推进，
	// 下次同步重拉同批增量重试，落库均幂等
	if err := e.stor.SetVersion(e.owner, s.key, meta.versionID, meta.version); err != nil {
		e.logger.Errorf("runIncSync set version: %v", err)
		return err
	}
	e.publish(s.event, meta.payload)
	return nil
}

// runFullSync 全量回退模板
//
// listLocalIDs → [verify：equal → 仅对齐游标 + publish] → fetchAll(仅收集) →
// clear → upsert → afterFull → SetVersion → publish
//
// fetch-then-swap：全量数据收集完成才清表换新（清表→写入之间仅本地操作无网络）。
// 拉取中途失败时本地旧数据完好、游标未动，避免"清表后拉取失败 → 本地列表空窗"
// 的感知丢失；重试时 IDHash 基于完整旧数据重校验，自愈路径不变。
//
// inc 为触发回退的增量响应元信息：verify 为 nil 时沿用其游标（黑名单），
// 事件载荷始终取 inc.payload。
func runFullSync[ITEM any](e *EntitySyncEngine, ctx context.Context, s fullSyncSpec[ITEM], inc incMeta) error {
	localIDs, err := s.listLocalIDs()
	if err != nil {
		e.logger.Errorf("runFullSync listLocalIDs: %v", err)
		return err
	}
	meta := fullMeta{versionID: inc.versionID, version: inc.version}
	if s.verify != nil {
		meta, err = s.verify(ctx, hash.HashStringSet(localIDs))
		if err != nil {
			e.logger.Errorf("runFullSync verify: %v", err)
			return err
		}
	}
	if meta.equal {
		// 本地 ID 集合与服务端一致：内容可信（历史增量已应用），仅对齐游标
		if err := e.stor.SetVersion(e.owner, s.key, meta.versionID, meta.version); err != nil {
			e.logger.Errorf("runFullSync set version: %v", err)
			return err
		}
		e.publish(s.event, inc.payload)
		return nil
	}
	all, err := s.fetchAll(ctx)
	if err != nil {
		e.logger.Errorf("runFullSync fetchAll: %v", err)
		return err
	}
	if err := s.clear(localIDs); err != nil {
		e.logger.Errorf("runFullSync clear: %v", err)
		return err
	}
	if err := s.upsert(e.owner, all); err != nil {
		e.logger.Errorf("runFullSync upsert: %v", err)
		return err
	}
	if s.afterFull != nil {
		if err := s.afterFull(ctx); err != nil {
			e.logger.Errorf("runFullSync afterFull: %v", err)
			return err
		}
	}
	// 游标最后落盘（commit-last）：附加步骤失败时游标不推进，下次同步重新走全量流程
	if err := e.stor.SetVersion(e.owner, s.key, meta.versionID, meta.version); err != nil {
		e.logger.Errorf("runFullSync set version: %v", err)
		return err
	}
	e.publish(s.event, inc.payload)
	return nil
}

// toPtrSlice 值切片 → 指针切片（元素为副本指针）
func toPtrSlice[T any](items []T) []*T {
	out := make([]*T, 0, len(items))
	for _, it := range items {
		out = append(out, ptrOf(it))
	}
	return out
}

// ptrOf 值转指针（参数为副本，循环内取地址安全）
func ptrOf[T any](v T) *T { return &v }

// === 好友 ===

// SyncFriends 好友增量同步（full=true 时 IDHash 校验 + 全量回退）
func (e *EntitySyncEngine) SyncFriends(ctx context.Context) error {
	return runIncSync(e, ctx,
		incSyncSpec[model.FriendInfo]{
			key:   storage.EntityFriends,
			event: events.EventFriendListSynced,
			fetchInc: func(ctx context.Context, vID string, ver uint64) (incMeta, incChanges[model.FriendInfo], error) {
				inc, err := e.rel.GetIncrementalFriends(ctx, e.owner, vID, ver)
				if err != nil {
					return incMeta{}, incChanges[model.FriendInfo]{}, err
				}
				return incMeta{versionID: inc.VersionID, version: inc.Version, full: inc.Full},
					incChanges[model.FriendInfo]{
						insert: toPtrSlice(inc.Insert),
						update: toPtrSlice(inc.Update),
						del:    inc.Delete,
					}, nil
			},
			upsert: e.stor.UpsertFriends,
			del:    e.stor.DeleteFriends,
		},
		fullSyncSpec[model.FriendInfo]{
			key:   storage.EntityFriends,
			event: events.EventFriendListSynced,
			listLocalIDs: func() ([]string, error) {
				return e.stor.ListFriendIDs(e.owner)
			},
			verify: func(ctx context.Context, localHash uint64) (fullMeta, error) {
				full, err := e.rel.GetFullFriendUserIDs(ctx, e.owner, localHash)
				if err != nil {
					return fullMeta{}, err
				}
				return fullMeta{versionID: full.VersionID, version: full.Version, equal: full.Equal}, nil
			},
			clear: func(localIDs []string) error {
				return e.stor.DeleteFriends(e.owner, localIDs)
			},
			fetchAll: func(ctx context.Context) ([]*model.FriendInfo, error) {
				var all []*model.FriendInfo
				err := e.pageFetch(ctx, func(p *model.RequestPagination) (int32, int, error) {
					total, friends, err := e.rel.GetFriendList(ctx, e.owner, p)
					if err != nil {
						return 0, 0, err
					}
					all = append(all, friends...)
					return total, len(friends), nil
				})
				return all, err
			},
			upsert: e.stor.UpsertFriends,
		})
}

// === 黑名单 ===

// SyncBlacks 黑名单增量同步（无 IDHash 校验接口，full=true 时直接分页全量重拉）
func (e *EntitySyncEngine) SyncBlacks(ctx context.Context) error {
	return runIncSync(e, ctx,
		incSyncSpec[model.BlackInfo]{
			key:   storage.EntityBlacks,
			event: events.EventBlackListSynced,
			fetchInc: func(ctx context.Context, vID string, ver uint64) (incMeta, incChanges[model.BlackInfo], error) {
				inc, err := e.rel.GetIncrementalBlacks(ctx, e.owner, vID, ver)
				if err != nil {
					return incMeta{}, incChanges[model.BlackInfo]{}, err
				}
				return incMeta{versionID: inc.VersionID, version: inc.Version, full: inc.Full},
					incChanges[model.BlackInfo]{
						insert: toPtrSlice(inc.Insert),
						update: toPtrSlice(inc.Update),
						del:    inc.Delete,
					}, nil
			},
			upsert: e.stor.UpsertBlacks,
			del:    e.stor.DeleteBlacks,
		},
		fullSyncSpec[model.BlackInfo]{
			key:   storage.EntityBlacks,
			event: events.EventBlackListSynced,
			listLocalIDs: func() ([]string, error) {
				return e.stor.ListBlackIDs(e.owner)
			},
			// 无 IDHash 校验接口：verify 为 nil，游标沿用增量响应，直接清表重拉
			clear: func(localIDs []string) error {
				return e.stor.DeleteBlacks(e.owner, localIDs)
			},
			fetchAll: func(ctx context.Context) ([]*model.BlackInfo, error) {
				var all []*model.BlackInfo
				err := e.pageFetch(ctx, func(p *model.RequestPagination) (int32, int, error) {
					total, blacks, err := e.rel.GetBlackList(ctx, e.owner, p)
					if err != nil {
						return 0, 0, err
					}
					all = append(all, blacks...)
					return total, len(blacks), nil
				})
				return all, err
			},
			upsert: e.stor.UpsertBlacks,
		})
}

// === 群（含群成员） ===

// SyncGroups 加入群增量同步；insert/update 的群逐个做成员增量
func (e *EntitySyncEngine) SyncGroups(ctx context.Context) error {
	// 全量回退：先收集所有群再一次性入库，随后逐群拉成员
	var allGroups []*model.GroupInfo
	// afterSync / afterFull 处理过的群 ID 集合 —— reconcile 跳过，避免重复 HTTP 请求
	handled := make(map[string]struct{})
	if err := runIncSync(e, ctx,
		incSyncSpec[model.GroupInfo]{
			key:   storage.EntityJoinGroups,
			event: events.EventGroupListSynced,
			fetchInc: func(ctx context.Context, vID string, ver uint64) (incMeta, incChanges[model.GroupInfo], error) {
				inc, err := e.group.GetIncrementalJoinGroups(ctx, e.owner, vID, ver)
				if err != nil {
					return incMeta{}, incChanges[model.GroupInfo]{}, err
				}
				return incMeta{versionID: inc.VersionID, version: inc.Version, full: inc.Full},
					incChanges[model.GroupInfo]{
						insert: toPtrSlice(inc.Insert),
						update: toPtrSlice(inc.Update),
						del:    inc.Delete,
					}, nil
			},
			upsert: e.stor.UpsertGroups,
			del: func(owner string, groupIDs []string) error {
				if err := e.stor.DeleteGroups(owner, groupIDs); err != nil {
					return err
				}
				return e.resetGroupMemberCursors(owner, groupIDs)
			},
			afterSync: func(ctx context.Context, ch incChanges[model.GroupInfo]) error {
				// 变更群逐个拉成员增量（insert 全是新群 → 全量成员；update → 带游标增量）
				for _, g := range ch.insert {
					if err := e.SyncGroupMembers(ctx, g.GroupID); err != nil {
						return fmt.Errorf("group %s members: %w", g.GroupID, err)
					}
					handled[g.GroupID] = struct{}{}
				}
				for _, g := range ch.update {
					if err := e.SyncGroupMembers(ctx, g.GroupID); err != nil {
						return fmt.Errorf("group %s members: %w", g.GroupID, err)
					}
					handled[g.GroupID] = struct{}{}
				}
				return nil
			},
		},
		fullSyncSpec[model.GroupInfo]{
			key:   storage.EntityJoinGroups,
			event: events.EventGroupListSynced,
			listLocalIDs: func() ([]string, error) {
				return e.stor.ListGroupIDs(e.owner)
			},
			verify: func(ctx context.Context, localHash uint64) (fullMeta, error) {
				full, err := e.group.GetFullJoinGroupIDs(ctx, e.owner, localHash)
				if err != nil {
					return fullMeta{}, err
				}
				return fullMeta{versionID: full.VersionID, version: full.Version, equal: full.Equal}, nil
			},
			clear: func(localIDs []string) error {
				if err := e.stor.DeleteGroups(e.owner, localIDs); err != nil {
					return err
				}
				return e.resetGroupMemberCursors(e.owner, localIDs)
			},
			fetchAll: func(ctx context.Context) ([]*model.GroupInfo, error) {
				err := e.pageFetch(ctx, func(p *model.RequestPagination) (int32, int, error) {
					total, groups, err := e.group.GetJoinedGroupList(ctx, e.owner, p)
					if err != nil {
						return 0, 0, err
					}
					allGroups = append(allGroups, groups...)
					return total, len(groups), nil
				})
				return allGroups, err
			},
			upsert: e.stor.UpsertGroups,
			afterFull: func(ctx context.Context) error {
				// 全量群都要成员
				for _, g := range allGroups {
					if err := e.SyncGroupMembers(ctx, g.GroupID); err != nil {
						return fmt.Errorf("group %s members: %w", g.GroupID, err)
					}
					handled[g.GroupID] = struct{}{}
				}
				return nil
			},
		}); err != nil {
		return err
	}
	return e.reconcileGroupMembers(ctx, handled)
}

// reconcileGroupMembers 群成员稳态校验 + 漏同步补偿
//
// 每次 SyncGroups 结束后调用，覆盖**所有本地群**（不管游标是否已存在）。
//
// 两类场景都能命中：
//  1. 稳态空增量（join-group update/insert 为空 → afterSync 无群可遍历）：
//     对每个本地群发一次成员增量，若版本追平则返回空、游标不动（幂等）。
//     解决推送通知丢失导致成员缓存永远陈旧的问题。
//  2. runFullSync 的 equal 短路（本地群 IDHash 与服务端一致 → afterFull 被跳过）：
//     从本地 storage 拿所有群补跑成员同步，兜住版本日志重建后成员全量被吞的场景。
//
// afterSync 已处理过的变更群会由调用方传入 skip 集合跳过（afterSync 刚跑过，
// 再跑一次只会收到空增量但多一次 HTTP 请求）。
func (e *EntitySyncEngine) reconcileGroupMembers(ctx context.Context, afterSyncHandled map[string]struct{}) error {
	groupIDs, err := e.stor.ListGroupIDs(e.owner)
	if err != nil {
		return err
	}
	for _, gid := range groupIDs {
		if _, skip := afterSyncHandled[gid]; skip {
			continue
		}
		if err := e.SyncGroupMembers(ctx, gid); err != nil {
			return fmt.Errorf("group %s members: %w", gid, err)
		}
	}
	return nil
}

// resetGroupMemberCursors 让指定群的成员同步游标失效（置 0），下次 SyncGroupMembers 走全量。
//
// DeleteGroups 会级联清空本地成员缓存，但不会清成员游标；游标若继续沿用，
// 退群后重新入群时服务端增量只包含「自己退出 + 自己加入」两条日志，其余成员不会重拉，
// 本地成员列表就只剩自己。因此删群时必须同时作废成员游标。
func (e *EntitySyncEngine) resetGroupMemberCursors(owner string, groupIDs []string) error {
	for _, gid := range groupIDs {
		key := fmt.Sprintf(storage.EntityGroupMembersFmt, gid)
		if err := e.stor.SetVersion(owner, key, "", 0); err != nil {
			return fmt.Errorf("reset group %s member cursor: %w", gid, err)
		}
	}
	return nil
}

// healStaleMemberCursor 修复历史脏缓存：本地成员只剩自己、但群成员数大于 1。
//
// 旧版本删群时未作废成员游标，退群再入群后增量只补回了申请人自己；
// 这类本地缓存无法靠后续增量自愈，检测到后把游标置 0 强制全量。
// 仅在「游标已推进 + 本地恰好只有自己 + 群成员数 > 1」时触发，避免正常群变更走全量。
func (e *EntitySyncEngine) healStaleMemberCursor(groupID, entityKey string) error {
	_, ver, err := e.stor.GetVersion(e.owner, entityKey)
	if err != nil || ver == 0 {
		return err
	}
	ids, err := e.stor.ListGroupMemberIDs(e.owner, groupID)
	if err != nil {
		return err
	}
	if len(ids) != 1 || ids[0] != e.owner {
		return nil
	}
	group, err := e.stor.GetGroup(e.owner, groupID)
	if err != nil {
		return err
	}
	if group == nil || group.MemberCount <= 1 {
		return nil
	}
	e.logger.Warnf("sync: stale group member cursor, force full sync, groupID=%s, localMembers=%d, memberCount=%d",
		groupID, len(ids), group.MemberCount)
	return e.stor.SetVersion(e.owner, entityKey, "", 0)
}

// SyncGroupMembers 单群成员增量同步（游标 key = groupMembers:<groupID>）
func (e *EntitySyncEngine) SyncGroupMembers(ctx context.Context, groupID string) error {
	entityKey := fmt.Sprintf(storage.EntityGroupMembersFmt, groupID)
	// if err := e.healStaleMemberCursor(groupID, entityKey); err != nil {
	// 	return err
	// }
	// 服务端在成员增量响应中可附带最新群信息（群信息变更时，如成员数变化），
	// 需在成员落库后一并刷新本地群缓存，否则群信息会长期陈旧。
	var piggybackGroup *model.GroupInfo
	return runIncSync(e, ctx,
		incSyncSpec[model.GroupMemberFullInfo]{
			key:   entityKey,
			event: events.EventGroupMemberSynced,
			fetchInc: func(ctx context.Context, vID string, ver uint64) (incMeta, incChanges[model.GroupMemberFullInfo], error) {
				inc, err := e.group.GetIncrementalGroupMembers(ctx, groupID, vID, ver)
				if err != nil {
					return incMeta{}, incChanges[model.GroupMemberFullInfo]{}, err
				}
				piggybackGroup = inc.Group
				return incMeta{versionID: inc.VersionID, version: inc.Version, full: inc.Full, payload: inc},
					incChanges[model.GroupMemberFullInfo]{
						insert: toPtrSlice(inc.Insert),
						update: toPtrSlice(inc.Update),
						del:    inc.Delete,
					}, nil
			},
			upsert: func(owner string, items []*model.GroupMemberFullInfo) error {
				return e.stor.UpsertGroupMembers(owner, groupID, items)
			},
			del: func(owner string, ids []string) error {
				return e.stor.DeleteGroupMembers(owner, groupID, ids)
			},
			afterSync: func(ctx context.Context, ch incChanges[model.GroupMemberFullInfo]) error {
				if piggybackGroup == nil {
					return nil
				}
				return e.stor.UpsertGroups(e.owner, []*model.GroupInfo{piggybackGroup})
			},
		},
		fullSyncSpec[model.GroupMemberFullInfo]{
			key:   entityKey,
			event: events.EventGroupMemberSynced,
			listLocalIDs: func() ([]string, error) {
				return e.stor.ListGroupMemberIDs(e.owner, groupID)
			},
			verify: func(ctx context.Context, localHash uint64) (fullMeta, error) {
				full, err := e.group.GetFullGroupMemberUserIDs(ctx, groupID, localHash)
				if err != nil {
					return fullMeta{}, err
				}
				return fullMeta{versionID: full.VersionID, version: full.Version, equal: full.Equal}, nil
			},
			clear: func(localIDs []string) error {
				return e.stor.DeleteGroupMembers(e.owner, groupID, localIDs)
			},
			fetchAll: func(ctx context.Context) ([]*model.GroupMemberFullInfo, error) {
				var all []*model.GroupMemberFullInfo
				err := e.pageFetchUint(ctx, func(p *model.RequestPagination) (uint32, int, error) {
					total, members, err := e.group.GetGroupMemberList(ctx, p, groupID, 0, "")
					if err != nil {
						return 0, 0, err
					}
					all = append(all, members...)
					return total, len(members), nil
				})
				return all, err
			},
			upsert: func(owner string, items []*model.GroupMemberFullInfo) error {
				return e.stor.UpsertGroupMembers(owner, groupID, items)
			},
		})
}

// === 会话 ===

// SyncConversations 会话增量同步
//
// 服务端会话 DTO 不含最新消息摘要（MsgInfo/latestMsgSendTime），摘要由 SDK 本地维护。
// 同步落库后为缺失摘要的会话用本地最新消息兜底补齐，保证本地会话列表可直接展示摘要。
func (e *EntitySyncEngine) SyncConversations(ctx context.Context) error {
	return runIncSync(e, ctx,
		incSyncSpec[model.Conversation]{
			key:   storage.EntityConversations,
			event: events.EventConversationSynced,
			fetchInc: func(ctx context.Context, vID string, ver uint64) (incMeta, incChanges[model.Conversation], error) {
				inc, err := e.conv.GetIncrementalConversations(ctx, e.owner, vID, ver)
				if err != nil {
					return incMeta{}, incChanges[model.Conversation]{}, err
				}
				// insert 与 update 合并为一次 upsert（会话 DTO 本身就是指针切片）
				ch := incChanges[model.Conversation]{del: inc.Delete}
				ch.insert = append(append([]*model.Conversation{}, inc.Insert...), inc.Update...)
				return incMeta{versionID: inc.VersionID, version: inc.Version, full: inc.Full}, ch, nil
			},
			upsert: e.stor.UpsertConversations,
			del:    e.stor.DeleteConversations,
			afterSync: func(ctx context.Context, ch incChanges[model.Conversation]) error {
				changed, err := e.storedConversationsByID(ctx, ch.insert)
				if err != nil {
					return err
				}
				return e.refreshConversationSummaries(changed)
			},
		},
		fullSyncSpec[model.Conversation]{
			key:   storage.EntityConversations,
			event: events.EventConversationSynced,
			listLocalIDs: func() ([]string, error) {
				return e.stor.ListConversationIDs(e.owner)
			},
			verify: func(ctx context.Context, localHash uint64) (fullMeta, error) {
				full, err := e.conv.GetFullConversationIDs(ctx, e.owner, localHash)
				if err != nil {
					return fullMeta{}, err
				}
				return fullMeta{versionID: full.VersionID, version: full.Version, equal: full.Equal}, nil
			},
			clear: func(localIDs []string) error {
				return e.stor.DeleteConversations(e.owner, localIDs)
			},
			fetchAll: func(ctx context.Context) ([]*model.Conversation, error) {
				return e.conv.GetAllConversations(ctx, e.owner)
			},
			upsert: e.stor.UpsertConversations,
			afterFull: func(ctx context.Context) error {
				stored, err := e.stor.ListConversations(e.owner)
				if err != nil {
					return err
				}
				return e.refreshConversationSummaries(stored)
			},
		})
}

// storedConversationsByID 按变更会话 ID 取出落库后的会话（upsert 已合并本地摘要）
func (e *EntitySyncEngine) storedConversationsByID(_ context.Context, changed []*model.Conversation) ([]*model.Conversation, error) {
	if len(changed) == 0 {
		return nil, nil
	}
	stored, err := e.stor.ListConversations(e.owner)
	if err != nil {
		return nil, err
	}
	byID := make(map[string]*model.Conversation, len(stored))
	for _, c := range stored {
		if c != nil {
			byID[c.ConversationID] = c
		}
	}
	out := make([]*model.Conversation, 0, len(changed))
	for _, c := range changed {
		if c == nil {
			continue
		}
		if sc := byID[c.ConversationID]; sc != nil {
			out = append(out, sc)
		}
	}
	return out, nil
}

// refreshConversationSummaries 用本地最新消息刷新会话摘要并落库
//
// 覆盖两类场景：会话完全没有摘要（首次同步/全量重建），以及会话摘要落后于
// 本地消息缓存（离线期间收到的新消息已在 SeqSync 入库但未被推送维护）。
// 本地最新消息不比现有摘要新时保持原值（发送消息不入消息缓存，摘要由发送回调维护）。
func (e *EntitySyncEngine) refreshConversationSummaries(convs []*model.Conversation) error {
	patches := make([]*model.Conversation, 0, len(convs))
	for _, c := range convs {
		if c == nil {
			continue
		}
		msg, err := e.stor.GetLatestMsg(e.owner, c.ConversationID)
		if err != nil {
			return err
		}
		if msg == nil {
			continue
		}
		if c.MsgInfo != nil && c.LatestMsgSendTime >= msg.SendTime {
			continue
		}
		c.MsgInfo = model.MsgInfoFromMsg(msg)
		c.LatestMsgSendTime = msg.SendTime
		patches = append(patches, c)
	}
	if len(patches) == 0 {
		return nil
	}
	return e.stor.UpsertConversations(e.owner, patches)
}

// === 分页全量拉取 helper ===

// pageFetch 通用分页循环：fetch 返回 (total, 本页条数, error)，直到拉完
func (e *EntitySyncEngine) pageFetch(ctx context.Context, fetch func(p *model.RequestPagination) (total int32, got int, err error)) error {
	pageNum := int32(1)
	for {
		p := &model.RequestPagination{PageNumber: pageNum, ShowNumber: fullPageSize}
		total, got, err := fetch(p)
		if err != nil {
			return err
		}
		if got < fullPageSize || int32(pageNum*fullPageSize) >= total {
			return nil
		}
		pageNum++
	}
}

// pageFetchUint total 为 uint32 的分页循环（GetGroupMemberList）
func (e *EntitySyncEngine) pageFetchUint(ctx context.Context, fetch func(p *model.RequestPagination) (total uint32, got int, err error)) error {
	pageNum := int32(1)
	for {
		p := &model.RequestPagination{PageNumber: pageNum, ShowNumber: fullPageSize}
		total, got, err := fetch(p)
		if err != nil {
			return err
		}
		if got < fullPageSize || uint32(pageNum*fullPageSize) >= total {
			return nil
		}
		pageNum++
	}
}
