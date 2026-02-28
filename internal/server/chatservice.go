package server

import (
	"encoding/json"
	"errors"
	"sync"

	"github.com/kurie222/GoDistributedChat/internal/public"
	"github.com/kurie222/GoDistributedChat/internal/server/model"
	"gorm.io/gorm"
)

// type chatService struct {
// }

var (
	// once      sync.Once
	handlemap map[int]any
)

// func Instance() *chatService {
// 	once.Do(func() {
// 		service = &chatService{}
// 		service.init()
// 	})
// 	return service
// }

func init() {
	handlemap = make(map[int]any)
	//初始化回调函数
	handlemap[public.REG_MSG] = register
	handlemap[public.LOGIN_MSG] = login
	handlemap[public.ONE_CHAT_MSG] = oneChat
	handlemap[public.OFFLINE_MSG] = offlineMsg
}

func GetHandle(msgid public.MsgID) (any, bool) {
	handle, ok := handlemap[msgid.MsgID]
	return handle, ok
}

func register(user model.User, db *gorm.DB) error {
	return db.Create(&user).Error
}

func login(user *model.User, db *gorm.DB) error {
	err := db.Where("username = ? AND password = ?", user.Username, user.Password).First(user).Error
	if err != nil {
		return err
	}
	if user.State == "online" {
		return errors.New("用户已在线")
	}
	user.State = "online"
	err = db.Save(user).Error
	if err != nil {
		return err
	}
	return err
}

func logout(user *model.User, db *gorm.DB) error {
	if user.ID == 0 {
		return errors.New("用户未登录")
	}
	user.State = "offline"
	err := db.Save(user).Error
	if err != nil {
		return err
	}
	return err
}

func oneChat(msg model.OneChatMsg, channelMap *map[int]chan model.Msg, channelMapMutex *sync.Mutex, db *gorm.DB) error {
	channelMapMutex.Lock()
	toUserChannel, ok := (*channelMap)[msg.ToUserID]
	channelMapMutex.Unlock()
	data, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	if ok {
		toUserChannel <- model.Msg{
			MsgID: public.ONE_CHAT_MSG,
			Data:  string(data),
		}
	} else {
		offlineMsg(msg, db)
	}
	return nil
}

func offlineMsg(msg model.OneChatMsg, db *gorm.DB) error {
	offlineMsg := model.OfflineMessage{
		UserID: msg.ToUserID,
	}
	bytes, _ := json.Marshal(msg)
	offlineMsg.Message = string(bytes)
	err := db.Create(&offlineMsg).Error
	if err != nil {
		return err
	}
	return nil
}

func getOfflineMsg(userID int, db *gorm.DB) ([]model.OneChatMsg, error) {
	var offlineMsgs []model.OfflineMessage
	err := db.Where("user_id = ?", userID).Find(&offlineMsgs).Error
	if err != nil {
		return nil, err
	}
	err = db.Where("user_id = ?", userID).Delete(&model.OfflineMessage{}).Error
	if err != nil {
		return nil, err
	}
	var oneChatMsgs []model.OneChatMsg
	for _, offlineMsg := range offlineMsgs {
		var oneChatMsg model.OneChatMsg
		err := json.Unmarshal([]byte(offlineMsg.Message), &oneChatMsg)
		if err != nil {
			return nil, err
		}
		oneChatMsgs = append(oneChatMsgs, oneChatMsg)
	}
	return oneChatMsgs, nil
}
