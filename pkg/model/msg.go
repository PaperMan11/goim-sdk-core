package model

import pbconstant "github.com/PaperMan11/goim/pkg/protocol/constant"

// IsStateChangeNotification 撤回/删除通知（2101/2102）是状态变更指令而非真实消息。
// 服务端自 2026-11-28 起不再为这类通知建独立 n_ 会话，而是与普通消息一同落在聊天
// 会话并占用其 seq，因此推送与 seq 补拉两条路径都会直接收到它们。客户端只应把
// tips 应用到已有消息，不做消息落库——落库会污染历史、摘要与未读数。
func IsStateChangeNotification(contentType int32) bool {
	return contentType == pbconstant.MsgRevokeNotification ||
		contentType == pbconstant.DeleteMsgsNotification
}

// IsStorablePushMsg 推送消息是否应写入本地消息缓存（作为聊天历史展示）。
//
// 服务端按可靠性级别把「是否落库」写在 Options["history"]（msgdispatcher
// buildMessageOptions）：好友增删、群资料/成员变更等 Reliable* 通知为 true，
// 需要展示；好友申请/审批、资料更新、已读回执、会话变更等实时信号为 false，
// 只触发缓存刷新与事件，不应进入会话历史，也不占 seq。
// 撤回/删除（2101/2102）虽是 history=true，但只应用 tips，不入缓存。
// 缺省（无 Options 的旧数据/老服务端）按可落库处理。
func IsStorablePushMsg(m *MsgData) bool {
	if m == nil || IsStateChangeNotification(m.ContentType) {
		return false
	}
	if v, ok := m.Options[pbconstant.IsHistory]; ok {
		return v
	}
	return true
}

// IsUnreadCount 消息是否计入本地未读数。
//
// 协议约定 Options["unreadCount"] 为 true 表示「不计入未读」：撤回（111）、已读回执、
// 正在输入等由 processMsgOptions 置 true，普通消息与需要提醒的通知由服务端置 false。
// 键缺省（无 Options 的旧数据/老服务端）按计入处理。
func IsUnreadCount(m *MsgData) bool {
	if m == nil {
		return false
	}
	if v, ok := m.Options[pbconstant.IsUnreadCount]; ok {
		return !v
	}
	return true
}

// IsConversationUpdate 消息是否更新本地会话摘要（预览与排序）。
//
// 协议约定 Options["conversationUpdate"] 缺省为更新；正在输入（113）等实时信号为
// false，不应改写会话列表预览，也不应把会话顶到最前。
// 键缺省（无 Options 的旧数据/老服务端）按更新处理。
func IsConversationUpdate(m *MsgData) bool {
	if m == nil {
		return true
	}
	if v, ok := m.Options[pbconstant.IsConversationUpdate]; ok {
		return v
	}
	return true
}

// MsgData 完整消息数据（字段与 JSON tag 对齐服务端 sdkws.MsgData）
type MsgData struct {
	SendID           string `json:"sendID,omitempty"`
	RecvID           string `json:"recvID,omitempty"`
	GroupID          string `json:"groupID,omitempty"`
	ClientMsgID      string `json:"clientMsgID,omitempty"`
	ServerMsgID      string `json:"serverMsgID,omitempty"`
	SenderPlatformID int32  `json:"senderPlatformID,omitempty"`
	SenderNickname   string `json:"senderNickname,omitempty"`
	SenderFaceURL    string `json:"senderFaceURL,omitempty"`

	SessionType int32  `json:"sessionType,omitempty"` // SessionTypeC2C / SessionTypeGroup
	MsgFrom     int32  `json:"msgFrom,omitempty"`     // MsgFromUser / MsgFromSystem
	ContentType int32  `json:"contentType,omitempty"`
	Content     string `json:"content,omitempty"`

	Seq        int64 `json:"seq,omitempty"`
	SendTime   int64 `json:"sendTime,omitempty"`
	CreateTime int64 `json:"createTime,omitempty"`
	Status     int32 `json:"status,omitempty"` // MsgStatus*
	IsRead     bool  `json:"isRead,omitempty"`

	// ConversationID 为 SDK 本地字段：服务端 MsgData 无此字段，
	// 由推送 map key / PullMsgs 归属计算后填充，供存储与同步使用
	ConversationID string `json:"conversationID,omitempty"`

	Options         map[string]bool  `json:"options,omitempty"`
	OfflinePushInfo *OfflinePushInfo `json:"offlinePushInfo,omitempty"`
	AtUserIDList    []string         `json:"atUserIDList,omitempty"`
	AttachedInfo    string           `json:"attachedInfo,omitempty"`
	Ex              string           `json:"ex,omitempty"`
}

// OfflinePushInfo 离线推送信息（对齐服务端 sdkws.OfflinePushInfo）
type OfflinePushInfo struct {
	Title         string `json:"title,omitempty"`
	Desc          string `json:"desc,omitempty"`
	Ex            string `json:"ex,omitempty"`
	IOSPushSound  string `json:"iOSPushSound,omitempty"`
	IOSBadgeCount bool   `json:"iOSBadgeCount,omitempty"`
}

// SendMsgResp 发送消息返回
type SendMsgResp struct {
	ClientMsgID string `json:"clientMsgID"`
	ServerMsgID string `json:"serverMsgID"`
	SendTime    int64  `json:"sendTime"`
	ModifyTime  int64  `json:"modifyTime"`
}

// PullMsgsResult 拉取消息结果
type PullMsgsResult struct {
	Msgs   []*MsgData `json:"msgs"`
	IsEnd  bool       `json:"isEnd"`
	EndSeq string     `json:"endSeq"`
}

// HistoryMsgsPage 服务端分页历史消息结果（单会话）
type HistoryMsgsPage struct {
	Msgs []*MsgData `json:"msgs"`
	// IsEnd 服务端标记的区间末尾（语义取决于 PullOrder，分页判断请用 HasMore）
	IsEnd bool `json:"isEnd"`
	// OldestSeq / NewestSeq 本页实际最小、最大 seq；继续向更早翻页时
	// 以 OldestSeq-1 作为下一次 beforeSeq
	OldestSeq int64 `json:"oldestSeq"`
	NewestSeq int64 `json:"newestSeq"`
	// HasMore 同方向是否可能还有下一批：降序看 OldestSeq > 1 且满页；
	// 升序看是否满页（再拉一次返回空页即到头）
	HasMore bool `json:"hasMore"`
}

// SeqRange 消息 seq 范围查询（Begin/End 对齐服务端 proto int64）
type SeqRange struct {
	ConversationID string `json:"conversationID"`
	Begin          int64  `json:"begin"`
	End            int64  `json:"end"`
	Num            int32  `json:"num"`
	Order          int32  `json:"order"` // PullOrderAsc / PullOrderDesc
}

// SearchMsgResult 搜索消息结果（对齐服务端 SearchMessageResp）
type SearchMsgResult struct {
	ChatLogsNum int32            `json:"chatLogsNum"`
	ChatLogs    []*SearchChatLog `json:"chatLogs"`
}

// SearchChatLog 搜索结果条目（对齐服务端 SearchChatLog）
type SearchChatLog struct {
	ChatLog   *ChatLog `json:"chatLog"`
	IsRevoked bool     `json:"isRevoked"`
}

// ChatLog 会话日志（对齐服务端 msg.ChatLog，搜索/漫游场景的扁平消息）
type ChatLog struct {
	ServerMsgID      string `json:"serverMsgID,omitempty"`
	ClientMsgID      string `json:"clientMsgID,omitempty"`
	SendID           string `json:"sendID,omitempty"`
	RecvID           string `json:"recvID,omitempty"`
	GroupID          string `json:"groupID,omitempty"`
	RecvNickname     string `json:"recvNickname,omitempty"`
	SenderPlatformID int32  `json:"senderPlatformID,omitempty"`
	SenderNickname   string `json:"senderNickname,omitempty"`
	SenderFaceURL    string `json:"senderFaceURL,omitempty"`
	GroupName        string `json:"groupName,omitempty"`
	SessionType      int32  `json:"sessionType,omitempty"`
	MsgFrom          int32  `json:"msgFrom,omitempty"`
	ContentType      int32  `json:"contentType,omitempty"`
	Content          string `json:"content,omitempty"`
	Status           int32  `json:"status,omitempty"`
	SendTime         int64  `json:"sendTime,omitempty"`
	CreateTime       int64  `json:"createTime,omitempty"`
	Ex               string `json:"ex,omitempty"`
	GroupFaceURL     string `json:"groupFaceURL,omitempty"`
	GroupMemberCount uint32 `json:"groupMemberCount,omitempty"`
	Seq              int64  `json:"seq,omitempty"`
}

// MsgSendStatus 消息发送状态回执
type MsgSendStatus struct {
	ClientMsgID string `json:"clientMsgID"`
	ServerMsgID string `json:"serverMsgID"`
	SendID      string `json:"sendID"`
	RecvID      string `json:"recvID"`
	Status      int32  `json:"status"` // MsgStatus*
	Reason      string `json:"reason,omitempty"`
}
