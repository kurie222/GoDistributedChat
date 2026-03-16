package public

const (
	LOGIN_MSG     = iota // 登录消息
	LOGIN_MSG_ACK        // 登录响应消息

	REG_MSG     // 注册消息
	REG_MSG_ACK // 注册响应消息

	ONE_CHAT_MSG             // 点对点聊天消息
	ONE_CHAT_MSG_SUCCESS_ACK // 点对点聊天响应消息
	ONE_CHAT_MSG_FAILED_ACK  // 点对点聊天响应消息
	OFFLINE_MSG              // 离线消息
	OFFLINE_MSG_DONE_ACK     // 离线消息拉取结束

	FRIEND_LIST_MSG     // 好友列表请求
	FRIEND_LIST_MSG_ACK // 好友列表响应

	ADD_FRIEND_MSG     // 添加好友消息
	ADD_FRIEND_MSG_ACK // 添加好友响应消息

	CREATE_GROUP_MSG // 创建群组消息
	CREATE_GROUP_MSG_ACK
	ADD_GROUP_MSG // 加入群组消息
	ADD_GROUP_MSG_ACK
	GROUP_CHAT_MSG // 群组聊天消息
	GROUP_CHAT_MSG_ACK
)

type MsgID struct {
	MsgID int `json:"msgid"`
}
