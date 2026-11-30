// Package sync 本地数据同步引擎（Phase 4.5）。
//
// 两个引擎：
//   - SeqSyncEngine：消息 seq gap 拉取（WS 1001/1002），登录后 / 重连后执行
//   - EntitySyncEngine：五类实体（好友 / 黑名单 / 群 / 群成员 / 会话）游标增量 + IDHash 全量回退
//
// 协议对齐服务端 docs/data-sync.md：
//   - 增量接口一次返回全部变更（无分批），resp 带 version + versionID 写回本地游标
//   - resp.full == true → 版本线变更 → GetFull*IDs(idHash) 校验：
//     equal=true → 本地 ID 集合与服务端一致，仅对齐游标
//     equal=false → 清本地表 + 分页全量拉取 + 写新游标
package sync

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	pbconstant "github.com/PaperMan11/goim/pkg/protocol/constant"
	pbsdk "github.com/PaperMan11/goim/pkg/protocol/sdkws"

	"github.com/PaperMan11/goim-sdk-core/pkg/events"
	"github.com/PaperMan11/goim-sdk-core/pkg/logger"
	"github.com/PaperMan11/goim-sdk-core/pkg/model"
	"github.com/PaperMan11/goim-sdk-core/pkg/storage"
	"github.com/PaperMan11/goim-sdk-core/pkg/utils/eventbus"
	"github.com/PaperMan11/goim-sdk-core/pkg/utils/timex"
)

// gapBatchSize 每批拉取的消息条数
const gapBatchSize = 100

// 批内缺口补拉参数。背景：服务端发送链路写通改造后（ack 前同步落库），同会话并发
// 发送仍存在毫秒级落库乱序窗口——游标（maxSeq）已推进到 seq N，但 N 之前某个 seq
// 的 insert 尚在另一并发路径中提交。拉取批返回的 seq 不连续时，短暂退避重拉给并发
// 提交让路；重试耗尽仍缺视为永久缺失（seq 已分配但消息崩溃丢失/已删，对齐服务端
// 「补拉连续 N 次为空视为已删」约定），跳过防止游标永久停滞。
const (
	gapHoleRetries    = 3
	gapHoleRetryDelay = 200 * time.Millisecond
)

// MsgSource SeqSyncEngine 的最小依赖（manager.MsgMgr 的子集）
type MsgSource interface {
	NewestSeq(ctx context.Context) (maxSeqs, minSeqs map[string]int64, err error)
	PullMsgBySeq(ctx context.Context, userID string, seqRanges []*model.SeqRange, order int32) (map[string]*model.PullMsgsResult, error)
}

// SummaryRefresher 会话摘要重算回调（撤回/删除后按本地最新消息回退摘要）。
// 由调用方（客户端）注入，负责并发串行化与事件发布，保证补拉通知路径与
// 客户端推送/发送路径共用同一把写锁。
type SummaryRefresher func(owner, conversationID string)

// SeqSyncEngine 消息 seq 同步引擎
type SeqSyncEngine struct {
	msg    MsgSource
	stor   storage.Storage
	owner  string
	bus    *eventbus.EventBus
	logger logger.Logger
	// refreshSummary 会话摘要重算回调，由客户端注入；nil 表示跳过重算（单测）
	refreshSummary SummaryRefresher
}

// NewSeqSyncEngine 构造消息同步引擎。refreshSummary 为会话摘要重算回调
// （可为 nil，表示不重算）。
func NewSeqSyncEngine(msg MsgSource, stor storage.Storage, owner string, bus *eventbus.EventBus, l logger.Logger, refreshSummary SummaryRefresher) *SeqSyncEngine {
	return &SeqSyncEngine{msg: msg, stor: stor, owner: owner, bus: bus, logger: l, refreshSummary: refreshSummary}
}

// Sync 执行 gap 拉取：
//
//  1. NewestSeq → 服务端各会话 maxSeq/minSeq
//  2. 对比本地游标 → 缺口 [localMax+1, serverMax]（本地无记录从 serverMin 开始）
//  3. 分批 PullMsgBySeq → UpsertMsgs → 游标逐批落盘（commit-last：游标写在消息入库后，
//     失败重试只重拉未完成批次，不重复已完成会话/批次）
//  4. 批内缺口有界补拉：收到的 seq 不连续（并发同步落库乱序的瞬时空洞）时游标停在
//     缺口前重拉；耗尽仍缺跳过并告警（视为已删/永久缺失）；补拉请求失败则游标停在
//     缺口前，留待下次同步
//  5. 单会话失败不中断其余会话（错误聚合返回，已成功会话进度已持久化）
//  6. 补拉到的撤回/删除通知实时应用到本地消息缓存；摘要重算推迟到该会话同步
//     结束后统一执行（每会话一次），避免用中间态反复刷写
//  7. Publish(EventSeqSynced)（仅全部会话成功，"数据已就绪"语义不变）
func (e *SeqSyncEngine) Sync(ctx context.Context) error {
	serverMax, serverMin, err := e.msg.NewestSeq(ctx)
	if err != nil {
		return fmt.Errorf("sync: newest seq: %w", err)
	}
	localMax, localMin, err := e.stor.GetMaxSeqs(e.owner)
	if err != nil {
		return fmt.Errorf("sync: get local seqs: %w", err)
	}
	if localMax == nil {
		localMax = map[string]int64{}
	}
	if localMin == nil {
		localMin = map[string]int64{}
	}

	// saveCursor 渐进落盘：每批消息入库后调用；失败重试从已持久化游标续拉。
	// 写入前与存储现值合并（游标只增不减）：WS 推送路径会并发地按连续 seq
	// 原子推进游标，整表覆盖写会让它倒退，下次同步又白拉一段已入库的消息。
	saveCursor := func() error {
		storedMax, storedMin, err := e.stor.GetMaxSeqs(e.owner)
		if err != nil {
			return fmt.Errorf("sync: get local seqs: %w", err)
		}
		for convID, v := range storedMax {
			if v > localMax[convID] {
				localMax[convID] = v
			}
		}
		for convID, v := range storedMin {
			if v > localMin[convID] {
				localMin[convID] = v
			}
		}
		if err := e.stor.SetMaxSeqs(e.owner, localMax, localMin); err != nil {
			return fmt.Errorf("sync: set local seqs: %w", err)
		}
		return nil
	}

	var errs []error
	minAdvanced := false
	for convID, svMax := range serverMax {
		// min 前移挪进会话循环：无 gap 的会话也能持久化 min 前移
		if svMin := serverMin[convID]; svMin > localMin[convID] {
			localMin[convID] = svMin
			minAdvanced = true
		}
		// 清理下界优先：PurgeMsgs / ClearLocalData 后 floor 可能高于本地游标，
		// 自动同步不得把本机主动放弃的历史重新拉回（floor 读取失败按 0 处理，不阻断同步）
		start := localMax[convID]
		if floor, ferr := e.stor.GetMsgFloor(e.owner, convID); ferr != nil {
			if e.logger != nil {
				e.logger.Warnf("sync: get msg floor of %s: %v (ignored)", convID, ferr)
			}
		} else if floor > start {
			start = floor
		}
		// 全量回填下界同理：本地无记录时从 max(floor, serverMin-1) 开始
		if svMin := serverMin[convID]; svMin > 0 && start < svMin-1 {
			start = svMin - 1
		}
		if svMax <= start {
			// 无缺口：仅 min 有前移时落盘一次（稳态零写盘）
			if minAdvanced {
				if err := saveCursor(); err != nil {
					errs = append(errs, fmt.Errorf("conversation %s: %w", convID, err))
				}
				minAdvanced = false
			}
			continue
		}

		// 本会话补拉到的撤回/删除通知所影响的会话：同步完成后统一重算摘要，
		// 批内/缺口补拉可能重复收到同一会话的多条通知，逐条刷新既浪费写盘，
		// 也会用未同步完的中间态覆盖摘要
		affected := make(map[string]struct{})

		next := start + 1
		for next <= svMax {
			batchStart := next // 本批起始 seq（防御分支用：拉取后游标必须越过它）
			end := next + gapBatchSize - 1
			if end > svMax {
				end = svMax
			}
			result, err := e.msg.PullMsgBySeq(ctx, e.owner, []*model.SeqRange{{
				ConversationID: convID,
				Begin:          next,
				End:            end,
				Num:            gapBatchSize,
				Order:          model.PullOrderAsc,
			}}, model.PullOrderAsc)
			if err != nil {
				// 会话隔离：本会话失败，记录错误继续其余会话
				errs = append(errs, fmt.Errorf("sync: pull msgs %s [%d,%d]: %w", convID, next, end, err))
				break
			}
			pr := result[convID]
			if pr == nil || len(pr.Msgs) == 0 {
				// 服务端无更多消息（seq 空洞或瞬时异常）：游标停在已收到的最大 seq，
				// 缺口留待下次同步重试（幂等）
				break
			}
			if err := e.stor.UpsertMsgs(e.owner, storableMsgs(pr.Msgs)); err != nil {
				errs = append(errs, fmt.Errorf("sync: upsert msgs %s: %w", convID, err))
				break
			}
			e.applyNotificationMsgs(convID, pr.Msgs, affected)
			last := pr.Msgs[len(pr.Msgs)-1].Seq
			got := make(map[int64]struct{}, len(pr.Msgs))
			for _, m := range pr.Msgs {
				got[m.Seq] = struct{}{}
			}

			// 批内缺口检测：收到的 seq 在 [batchStart, last] 内不连续时，游标先停在
			// 首个缺口前落盘（补拉失败/部分成功时都不越过未确认区间），缺口区间
			// 有界补拉后再统一推进游标
			if hole := firstHole(got, batchStart, last); hole > 0 {
				localMax[convID] = max(localMax[convID], hole-1)
				if err := saveCursor(); err != nil {
					errs = append(errs, fmt.Errorf("conversation %s: %w", convID, err))
					break
				}
				hole, rerr := e.fillHole(ctx, convID, got, hole, last, affected)
				if rerr != nil {
					// 补拉失败（未知状态不跳过）：游标已停在缺口前，本会话剩余
					// 批次留待下次同步；已入库消息下轮幂等重拉
					errs = append(errs, fmt.Errorf("sync: hole retry %s [%d,%d]: %w", convID, hole, last-1, rerr))
					break
				}
				if hole > 0 && e.logger != nil {
					e.logger.Warnf("sync: conversation %s hole seq %d (batch [%d,%d]) unfilled after %d retries, skipped",
						convID, hole, batchStart, last, gapHoleRetries)
				}
			}
			localMax[convID] = max(localMax[convID], last)

			if err := saveCursor(); err != nil {
				errs = append(errs, fmt.Errorf("conversation %s: %w", convID, err))
				break
			}

			if pr.IsEnd {
				break // 服务端标记本区间已拉完
			}
			next = localMax[convID] + 1
			if next <= batchStart {
				// 防御：游标未前进（last.Seq 异常或解析失败）→ 跳到本批 end，避免死循环。
				// 必须对比本批起始 batchStart：若对比缺口起点 start，只能保护第一批，
				// 后续批次游标停滞时会无限拉取同一区间
				localMax[convID] = end
				next = end + 1
			}
		}

		// 本会话同步结束（消息已全部入库、撤回/删除状态已应用）后再重算摘要，
		// 保证摘要基于完整的最新本地消息，且每个受影响会话只写一次
		for conv := range affected {
			e.refreshConversationSummary(conv)
		}
	}

	// 尾部落盘：min 前移未被批内落盘覆盖时（如全部会话无 gap、或失败会话的 min 前移）
	if minAdvanced {
		if err := saveCursor(); err != nil {
			errs = append(errs, err)
		}
	}

	// 全部会话成功才发事件（"数据已就绪"语义）；失败聚合返回，重试只拉未完成部分
	if err := errors.Join(errs...); err != nil {
		return err
	}

	if e.bus != nil {
		e.bus.Publish(events.EventSeqSynced, events.Event{
			Type:      events.EventSeqSynced,
			Timestamp: timex.UnixMilli(),
		})
	}
	return nil
}

// fillHole 对批内缺口区间 [hole, last-1] 做有界补拉（last 本身已收到，区间宽度
// 不超过单批）。瞬时空洞（并发同步落库乱序）退避重拉即可补齐；耗尽重试仍缺则
// 放弃，返回剩余的首个缺口 seq（调用方跳过，游标越过缺口推进）。
// 补拉请求/入库失败返回错误——未知状态不跳过，调用方将游标停在缺口前留待下次同步。
// got 为本批已收到的 seq 集合，补拉结果原地累积其中。
func (e *SeqSyncEngine) fillHole(ctx context.Context, convID string, got map[int64]struct{}, hole, last int64, affected map[string]struct{}) (int64, error) {
	for attempt := 0; attempt < gapHoleRetries; attempt++ {
		time.Sleep(gapHoleRetryDelay)
		result, err := e.msg.PullMsgBySeq(ctx, e.owner, []*model.SeqRange{{
			ConversationID: convID,
			Begin:          hole,
			End:            last - 1,
			Num:            gapBatchSize,
			Order:          model.PullOrderAsc,
		}}, model.PullOrderAsc)
		if err != nil {
			return hole, err
		}
		pr := result[convID]
		if pr == nil || len(pr.Msgs) == 0 {
			continue
		}
		if err := e.stor.UpsertMsgs(e.owner, storableMsgs(pr.Msgs)); err != nil {
			return hole, err
		}
		e.applyNotificationMsgs(convID, pr.Msgs, affected)
		for _, m := range pr.Msgs {
			got[m.Seq] = struct{}{}
		}
		if hole = firstHole(got, hole, last); hole == 0 {
			return 0, nil // 缺口已补齐
		}
	}
	return hole, nil
}

// firstHole 返回 [begin, end] 内首个不在 got 中的 seq（0 表示连续无洞；
// begin > end 时无洞）
func firstHole(got map[int64]struct{}, begin, end int64) int64 {
	for s := begin; s <= end; s++ {
		if _, ok := got[s]; !ok {
			return s
		}
	}
	return 0
}

// storableMsgs 过滤状态变更通知，只返回可落入本地消息缓存的真实消息。
// 这类通知只承载"改写/删除已有消息"的指令，不是真实消息内容：落库会污染会话历史、
// 摘要与未读数（服务端配置 UnreadCount=false，本地未读却按消息条数推导），
// 因此只通过 applyNotificationMsgs 应用 tips，不入消息缓存。
func storableMsgs(msgs []*model.MsgData) []*model.MsgData {
	out := make([]*model.MsgData, 0, len(msgs))
	for _, m := range msgs {
		if m == nil || model.IsStateChangeNotification(m.ContentType) {
			continue
		}
		out = append(out, m)
	}
	return out
}

// applyNotificationMsgs 把本次补拉到的消息里的撤回/删除 tips 应用到本地缓存。
// 服务端已把 2101/2102 与普通消息一同落在聊天会话（占用其 seq），不再只针对 n_
// 通知会话；tips 携带的原会话 ID 才是真正要改写/删除的目标会话。
// affected 累积受影响的原会话，由调用方在该会话同步完成后再统一重算摘要。
func (e *SeqSyncEngine) applyNotificationMsgs(convID string, msgs []*model.MsgData, affected map[string]struct{}) {
	for _, m := range msgs {
		switch m.ContentType {
		case pbconstant.MsgRevokeNotification:
			tip := &pbsdk.RevokeMsgTips{}
			if err := json.Unmarshal([]byte(notificationDetail(m.Content)), tip); err != nil {
				continue
			}
			conv := tip.ConversationID
			if conv == "" {
				conv = convID
			}
			if tip.Seq > 0 {
				if err := e.stor.MarkMsgsRevoked(e.owner, conv, []int64{tip.Seq}); err != nil && e.logger != nil {
					e.logger.Warnf("sync: mark revoked %s seq %d: %v", conv, tip.Seq, err)
				}
				affected[conv] = struct{}{}
			}
			if e.bus != nil {
				e.bus.Publish(events.EventRevokeMsg, tip)
			}
		case pbconstant.DeleteMsgsNotification:
			tip := &pbsdk.DeleteMsgsTips{}
			if err := json.Unmarshal([]byte(notificationDetail(m.Content)), tip); err != nil {
				continue
			}
			conv := tip.ConversationID
			if conv == "" {
				conv = convID
			}
			if len(tip.Seqs) > 0 {
				if err := e.stor.DeleteMsgs(e.owner, conv, tip.Seqs); err != nil && e.logger != nil {
					e.logger.Warnf("sync: delete msgs %s: %v", conv, err)
				}
				affected[conv] = struct{}{}
			}
			if e.bus != nil {
				e.bus.Publish(events.EventDeleteMsgs, tip)
			}
		}
	}
}

// refreshConversationSummary 撤回/删除后重算会话摘要；实现由客户端注入，
// 锁与事件发布都在注入方，避免同步引擎与客户端各持一把锁。
func (e *SeqSyncEngine) refreshConversationSummary(conversationID string) {
	if e.owner == "" || e.refreshSummary == nil {
		return
	}
	e.refreshSummary(e.owner, conversationID)
}

// notificationDetail 取出 NotificationElem.detail；兼容直接存 tips 的旧数据。
func notificationDetail(content string) string {
	var elem struct {
		Detail string `json:"detail"`
	}
	if err := json.Unmarshal([]byte(content), &elem); err == nil && elem.Detail != "" {
		return elem.Detail
	}
	return content
}
