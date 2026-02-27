package model

type Msg struct {
	MsgID int    `json:"msgid"`
	Data  string `json:"data"`
}

type OneChatMsg struct {
	Data       string `json:"data"`
	FromUserID int    `json:"from_user_id"`
	ToUserID   int    `json:"to_user_id"`
}
