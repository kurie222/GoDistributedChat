package public

const (
	LOGIN_MSG     = iota // 登录消息
	LOGIN_MSG_ACK        // 登录响应消息

	REG_MSG     // 注册消息
	REG_MSG_ACK // 注册响应消息

	ONE_CHAT_MSG // 点对点聊天消息
	OFFLINE_MSG  // 离线消息

	ADD_FRIEND_MSG // 添加好友消息

	CREATE_GROUP_MSG // 创建群组消息
	ADD_GROUP_MSG    // 加入群组消息
	GROUP_CHAT_MSG   // 群组聊天消息

)

type MsgID struct {
	MsgID int `json:"msgid"`
}
