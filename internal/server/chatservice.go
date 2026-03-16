package server

import (
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"sync"

	"github.com/kurie222/GoDistributedChat/internal/public"
	"github.com/kurie222/GoDistributedChat/internal/public/model"
	"gorm.io/gorm"
)

var (
	handlemap map[int]any
)

func init() {
	handlemap = make(map[int]any)
	handlemap[public.REG_MSG] = register
	handlemap[public.LOGIN_MSG] = login
	handlemap[public.ONE_CHAT_MSG] = oneChat
	handlemap[public.OFFLINE_MSG] = getOfflineMsg
	handlemap[public.FRIEND_LIST_MSG] = getFriendList
	handlemap[public.ADD_FRIEND_MSG] = addFriend
	handlemap[public.CREATE_GROUP_MSG] = createGroup
	handlemap[public.ADD_GROUP_MSG] = addGroup
	handlemap[public.GROUP_CHAT_MSG] = groupChat
}

func GetHandle(msgid public.MsgID) (any, bool) {
	handle, ok := handlemap[msgid.MsgID]
	return handle, ok
}

func register(user *model.User, db *gorm.DB) error {
	return db.Create(user).Error
}

func RandToken(n int) string {
	b := make([]byte, n)
	rand.Read(b)
	return hex.EncodeToString(b)
}

func login(user *model.User, db *gorm.DB) (error, string) {
	err := db.Where("username = ? AND password = ?", user.Username, user.Password).First(user).Error
	var randomToken string
	if err != nil {
		return err, randomToken
	}
	if user.State == "online" {
		return errors.New("用户已在线"), randomToken
	}
	user.State = "online"
	err = db.Save(user).Error
	if err != nil {
		return err, randomToken
	}
	randomToken = RandToken(16)
	token := model.Token{UserID: user.ID, Token: randomToken}
	err = db.Create(&token).Error
	if err != nil {
		return err, randomToken
	}
	return nil, randomToken
}

func logout(db *gorm.DB, token model.Token) error {
	var user model.User
	db.Model(model.User{}).Where("id = ?", token.UserID).First(&user)
	if user.ID == 0 {
		return errors.New("用户未登录")
	}
	var newToken model.Token
	db.Model(model.Token{}).Where("userID = ? AND token = ?", user.ID, token.Token).First(&newToken)
	if newToken.ID == 0 || newToken.UserID != user.ID {
		return errors.New("无效的token")
	}
	db.Delete(&newToken)
	user.State = "offline"
	err := db.Save(user).Error
	if err != nil {
		return err
	}
	return nil
}

func oneChat(msg model.OneChatMsg, channelMap *map[int]chan model.Msg, channelMapMutex *sync.Mutex, db *gorm.DB) error {
	if msg.FromUser == "" {
		username, err := getUserName(msg.FromUserID, db)
		if err == nil {
			msg.FromUser = username
		}
	}

	channelMapMutex.Lock()
	toUserChannel, ok := (*channelMap)[msg.ToUserID]
	channelMapMutex.Unlock()

	dataMap, err := structToMap(msg)
	if err != nil {
		return err
	}

	if ok {
		toUserChannel <- model.Msg{MsgID: public.ONE_CHAT_MSG, Data: dataMap}
		return nil
	}
	return saveOfflineMessage(msg.ToUserID, model.Msg{MsgID: public.ONE_CHAT_MSG, Data: dataMap}, db)
}

func groupChat(msg model.GroupChatMsg, channelMap *map[int]chan model.Msg, channelMapMutex *sync.Mutex, db *gorm.DB) error {
	var membership model.GroupUser
	if err := db.Where("group_id = ? AND user_id = ?", msg.GroupID, msg.FromUserID).First(&membership).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return errors.New("你不在该群中")
		}
		return err
	}

	if msg.FromUser == "" {
		username, err := getUserName(msg.FromUserID, db)
		if err == nil {
			msg.FromUser = username
		}
	}

	var members []model.GroupUser
	if err := db.Where("group_id = ?", msg.GroupID).Find(&members).Error; err != nil {
		return err
	}

	dataMap, err := structToMap(msg)
	if err != nil {
		return err
	}

	for _, member := range members {
		if member.UserID == msg.FromUserID {
			continue
		}
		channelMapMutex.Lock()
		toUserChannel, ok := (*channelMap)[member.UserID]
		channelMapMutex.Unlock()
		if ok {
			toUserChannel <- model.Msg{MsgID: public.GROUP_CHAT_MSG, Data: dataMap}
			continue
		}
		if err := saveOfflineMessage(member.UserID, model.Msg{MsgID: public.GROUP_CHAT_MSG, Data: dataMap}, db); err != nil {
			return err
		}
	}
	return nil
}

func addFriend(req model.AddFriendReq, db *gorm.DB) error {
	if req.UserID == req.FriendID {
		return errors.New("不能添加自己为好友")
	}

	var user model.User
	if err := db.First(&user, req.UserID).Error; err != nil {
		return errors.New("当前用户不存在")
	}
	if err := db.First(&user, req.FriendID).Error; err != nil {
		return errors.New("目标用户不存在")
	}

	var exist model.Friend
	err := db.Where("user_id = ? AND friend_id = ?", req.UserID, req.FriendID).First(&exist).Error
	if err == nil {
		return errors.New("已经添加过该好友")
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}

	relationship := model.Friend{UserID: req.UserID, FriendID: req.FriendID}
	return db.Create(&relationship).Error
}

func createGroup(req model.CreateGroupReq, db *gorm.DB) (model.Group, error) {
	if req.GroupName == "" {
		return model.Group{}, errors.New("群名称不能为空")
	}

	group := model.Group{GroupName: req.GroupName, GroupDesc: req.GroupDesc}
	if err := db.Create(&group).Error; err != nil {
		return model.Group{}, err
	}

	creator := model.GroupUser{GroupID: group.ID, UserID: req.UserID, GroupRole: "creator"}
	if err := db.Create(&creator).Error; err != nil {
		return model.Group{}, err
	}
	return group, nil
}

func addGroup(req model.AddGroupReq, db *gorm.DB) error {
	var group model.Group
	if err := db.First(&group, req.GroupID).Error; err != nil {
		if errors.Is(err, gorm.ErrRecordNotFound) {
			return errors.New("群不存在")
		}
		return err
	}

	var exist model.GroupUser
	err := db.Where("group_id = ? AND user_id = ?", req.GroupID, req.UserID).First(&exist).Error
	if err == nil {
		return errors.New("你已在该群中")
	}
	if !errors.Is(err, gorm.ErrRecordNotFound) {
		return err
	}

	member := model.GroupUser{GroupID: req.GroupID, UserID: req.UserID, GroupRole: "member"}
	return db.Create(&member).Error
}

func getFriendList(userID int, db *gorm.DB) ([]model.FriendInfo, error) {
	var friends []model.Friend
	if err := db.Where("user_id = ?", userID).Find(&friends).Error; err != nil {
		return nil, err
	}

	friendInfos := make([]model.FriendInfo, 0, len(friends))
	for _, relation := range friends {
		var u model.User
		if err := db.First(&u, relation.FriendID).Error; err != nil {
			if errors.Is(err, gorm.ErrRecordNotFound) {
				continue
			}
			return nil, err
		}
		friendInfos = append(friendInfos, model.FriendInfo{ID: u.ID, Username: u.Username})
	}
	return friendInfos, nil
}

func getOfflineMsg(userID int, db *gorm.DB) ([]model.Msg, error) {
	var offlineMsgs []model.OfflineMessage
	err := db.Where("user_id = ?", userID).Find(&offlineMsgs).Error
	if err != nil {
		return nil, err
	}
	err = db.Where("user_id = ?", userID).Delete(&model.OfflineMessage{}).Error
	if err != nil {
		return nil, err
	}

	msgs := make([]model.Msg, 0, len(offlineMsgs))
	for _, offline := range offlineMsgs {
		var msg model.Msg
		err := json.Unmarshal([]byte(offline.Message), &msg)
		if err == nil {
			msgs = append(msgs, msg)
			continue
		}

		// 兼容旧格式：仅存了 OneChatMsg。
		var oneChat model.OneChatMsg
		if err := json.Unmarshal([]byte(offline.Message), &oneChat); err == nil {
			dataMap, mapErr := structToMap(oneChat)
			if mapErr != nil {
				return nil, mapErr
			}
			msgs = append(msgs, model.Msg{MsgID: public.ONE_CHAT_MSG, Data: dataMap})
			continue
		}
	}
	return msgs, nil
}

func saveOfflineMessage(userID int, payload model.Msg, db *gorm.DB) error {
	bytes, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	offline := model.OfflineMessage{UserID: userID, Message: string(bytes)}
	return db.Create(&offline).Error
}

func getUserName(userID int, db *gorm.DB) (string, error) {
	var user model.User
	if err := db.First(&user, userID).Error; err != nil {
		return "", err
	}
	return user.Username, nil
}

func structToMap(v any) (map[string]any, error) {
	bytes, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	result := make(map[string]any)
	if err := json.Unmarshal(bytes, &result); err != nil {
		return nil, err
	}
	return result, nil
}
