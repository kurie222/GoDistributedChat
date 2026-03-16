package model

type Msg struct {
	MsgID int            `json:"msgid"`
	Data  map[string]any `json:"data"`
}

type OneChatMsg struct {
	Data       string `json:"data"`
	FromUserID int    `json:"from_user_id"`
	FromUser   string `json:"from_user"`
	ToUserID   int    `json:"to_user_id"`
}

type LoginMsg struct {
	UserInfo User   `json:"userInfo"`
	Error    string `json:"error"`
}

type RegMsg struct {
	UserInfo User   `json:"userInfo"`
	Error    string `json:"error"`
}

type ChatMsg struct {
	MsgID    int  `json:"msgid"`
	UserInfo User `json:"userInfo"`
}

type FriendListReq struct {
	UserID int `json:"user_id"`
}

type FriendInfo struct {
	ID       int    `json:"id"`
	Username string `json:"username"`
}

type FriendListAck struct {
	Friends []FriendInfo `json:"friends"`
	Error   string       `json:"error"`
}

type AddFriendReq struct {
	UserID   int `json:"user_id"`
	FriendID int `json:"friend_id"`
}

type CreateGroupReq struct {
	UserID    int    `json:"user_id"`
	GroupName string `json:"group_name"`
	GroupDesc string `json:"group_desc"`
}

type AddGroupReq struct {
	UserID  int `json:"user_id"`
	GroupID int `json:"group_id"`
}

type GroupChatMsg struct {
	GroupID    int    `json:"group_id"`
	FromUserID int    `json:"from_user_id"`
	FromUser   string `json:"from_user"`
	Data       string `json:"data"`
}
