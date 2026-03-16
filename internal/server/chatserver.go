package server

import (
	// "bufio"
	// "bytes"
	// "context"
	// "encoding/json"
	"fmt"
	// "net"
	"sync"

	"github.com/gin-gonic/gin"
	// "github.com/kurie222/GoDistributedChat/internal/public"
	"github.com/kurie222/GoDistributedChat/internal/public/model"
	"gorm.io/driver/mysql"
	"gorm.io/gorm"
)

var (
	channelMap      map[int]chan model.Msg
	channelMapMutex sync.Mutex
)

func migrate(db *gorm.DB) {
	db.AutoMigrate(&model.User{})
	db.AutoMigrate(&model.Friend{})
	db.AutoMigrate(&model.Group{})
	db.AutoMigrate(&model.GroupUser{})
	db.AutoMigrate(&model.OfflineMessage{})
	db.AutoMigrate(&model.Token{})
	fmt.Println("迁移成功")
}

func Start(ip string, port string) {
	gin.SetMode(gin.ReleaseMode)

	dsn := "root:123456@tcp(localhost:3306)/oj_sys?charset=utf8mb4&parseTime=True&loc=Local"
	db, err := gorm.Open(mysql.Open(dsn), &gorm.Config{})
	if err != nil {
		panic("failed to connect database")
	}
	sqlDB, err := db.DB()
	if err != nil {
		panic("failed to get database instance")
	}
	defer sqlDB.Close()
	migrate(db)
	// ln, err := net.Listen("tcp", ip+":"+fmt.Sprintf("%s", port))
	// if err != nil {
	// 	panic("connection error")
	// }
	r := gin.New()
	r.Use(gin.Recovery())
	r.POST("/login", func(c *gin.Context) {
		var user model.User
		if err := c.ShouldBindJSON(&user); err != nil {
			c.JSON(400, gin.H{"error": "请求格式错误"})
			return
		}
		err, token := login(&user, db)
		if err != nil {
			c.JSON(401, gin.H{"error": "登录失败: " + err.Error()})
			return
		}
		c.JSON(200, gin.H{"message": "登录成功", "user_id": user.ID, "token": token})
	})
	r.POST("/register", func(c *gin.Context) {
		var user model.User
		if err := c.ShouldBindJSON(&user); err != nil {
			c.JSON(400, gin.H{"error": "请求格式错误"})
			return
		}
		err := register(&user, db)
		if err != nil {
			c.JSON(500, gin.H{"error": "注册失败: " + err.Error()})
			return
		}
		c.JSON(200, gin.H{"message": "注册成功", "user_id": user.ID})
	})
	r.POST("/logout", func(c *gin.Context) {
		var data map[string]any
		if err := c.ShouldBindJSON(&data); err != nil {
			c.JSON(400, gin.H{"error": "请求格式错误"})
			return
		}
		userID, _ := data["user_id"].(float64)
		token := model.Token{
			UserID: int(userID),
			Token:  data["token"].(string),
		}
		err := logout(db, token)
		if err != nil {
			c.JSON(400, gin.H{"error": "登出失败: " + err.Error()})
			return
		}
		c.JSON(200, gin.H{"message": "登出成功"})
	})
	r.Run(ip + ":" + port)
}

// func sendJsonMsg(conn *net.Conn, msg model.Msg) {
// 	jsonData, _ := json.Marshal(msg)
// 	jsonData = append(jsonData, '\n')
// 	(*conn).Write(jsonData)
// }

// func readServer(conn net.Conn, db *gorm.DB, channel chan model.Msg, cancel context.CancelFunc) {
// 	r := bufio.NewReader(conn)
// 	var nowUser model.User
// 	defer func() {
// 		if nowUser.ID != 0 {
// 			fmt.Printf("用户 %d 断开连接\n", nowUser.ID)
// 			logout(&nowUser, db)
// 		}
// 	}()

// 	for {
// 		rawMsg, err := r.ReadBytes('\n')
// 		if err != nil {
// 			cancel()
// 			return
// 		}
// 		fmt.Printf("收到消息: %s", string(rawMsg))
// 		rawMsg = bytes.TrimSpace(rawMsg)
// 		var req model.Msg
// 		if err := json.Unmarshal(rawMsg, &req); err != nil {
// 			panic(err)
// 		}
// 		msgid := public.MsgID{MsgID: req.MsgID}
// 		handle, ok := GetHandle(msgid)
// 		if !ok {
// 			fmt.Printf("未找到消息ID %d 的处理函数\n", msgid.MsgID)
// 			continue
// 		}
// 		switch msgid.MsgID {
// 		case public.REG_MSG:
// 			var user model.User
// 			if err := mapToStruct(req.Data, &user); err != nil {
// 				panic(err)
// 			}
// 			err := handle.(func(*model.User, *gorm.DB) error)(&user, db)
// 			resp := map[string]any{
// 				"userInfo": user,
// 			}
// 			if err != nil {
// 				fmt.Printf("注册失败: %v\n", err)
// 				resp["error"] = "注册失败: " + err.Error()
// 				channel <- model.Msg{
// 					MsgID: public.REG_MSG_ACK,
// 					Data:  resp,
// 				}
// 			} else {
// 				fmt.Println("注册成功: user_id =", user.ID)
// 				resp["error"] = "注册成功"
// 				channel <- model.Msg{
// 					MsgID: public.REG_MSG_ACK,
// 					Data:  resp,
// 				}
// 			}
// 		case public.LOGIN_MSG:
// 			if err := mapToStruct(req.Data, &nowUser); err != nil {
// 				panic(err)
// 			}
// 			err := handle.(func(*model.User, *gorm.DB) error)(&nowUser, db)
// 			if err != nil {
// 				fmt.Printf("登录失败: %v\n", err)
// 				channel <- model.Msg{
// 					MsgID: public.LOGIN_MSG_ACK,
// 					Data: map[string]any{
// 						"userInfo": nowUser,
// 						"error":    "登录失败: " + err.Error(),
// 					},
// 				}
// 			} else {
// 				fmt.Println("登录成功: user_id =", nowUser.ID)
// 				channelMapMutex.Lock()
// 				channelMap[nowUser.ID] = channel
// 				channelMapMutex.Unlock()
// 				channel <- model.Msg{
// 					MsgID: public.LOGIN_MSG_ACK,
// 					Data: map[string]any{
// 						"userInfo": nowUser,
// 						"error":    "登录成功",
// 					},
// 				}
// 			}
// 		case public.ONE_CHAT_MSG:
// 			var oneChatMsg model.OneChatMsg
// 			if err := mapToStruct(req.Data, &oneChatMsg); err != nil {
// 				fmt.Printf("消息格式错误: %v\n", err)
// 				channel <- model.Msg{
// 					MsgID: public.ONE_CHAT_MSG_FAILED_ACK,
// 					Data:  map[string]any{"error": "消息格式错误"},
// 				}
// 				continue
// 			}
// 			err := handle.(func(model.OneChatMsg, *map[int]chan model.Msg, *sync.Mutex, *gorm.DB) error)(oneChatMsg, &channelMap, &channelMapMutex, db)
// 			if err != nil {
// 				fmt.Printf("处理点对点聊天消息失败: %v\n", err)
// 				channel <- model.Msg{
// 					MsgID: public.ONE_CHAT_MSG_FAILED_ACK,
// 					Data:  map[string]any{"error": "消息处理失败: " + err.Error()},
// 				}
// 			} else {
// 				fmt.Printf("点对点聊天消息处理成功: from_user_id=%d, to_user_id=%d\n", oneChatMsg.FromUserID, oneChatMsg.ToUserID)
// 				channel <- model.Msg{
// 					MsgID: public.ONE_CHAT_MSG_SUCCESS_ACK,
// 					Data:  map[string]any{"error": "消息已处理"},
// 				}
// 			}
// 		case public.OFFLINE_MSG:
// 			var chatMsg model.ChatMsg
// 			if err := mapToStruct(req.Data, &chatMsg); err != nil {
// 				fmt.Printf("消息格式错误: %v\n", err)
// 				continue
// 			}
// 			msgSlice, err := handle.(func(int, *gorm.DB) ([]model.Msg, error))(chatMsg.UserInfo.ID, db)
// 			if err != nil {
// 				channel <- model.Msg{MsgID: public.OFFLINE_MSG_DONE_ACK, Data: map[string]any{"error": err.Error()}}
// 				continue
// 			}
// 			for _, offlineMsg := range msgSlice {
// 				channel <- offlineMsg
// 			}
// 			channel <- model.Msg{
// 				MsgID: public.OFFLINE_MSG_DONE_ACK,
// 				Data:  map[string]any{"error": ""},
// 			}
// 		case public.FRIEND_LIST_MSG:
// 			var reqMsg model.FriendListReq
// 			if err := mapToStruct(req.Data, &reqMsg); err != nil {
// 				channel <- model.Msg{MsgID: public.FRIEND_LIST_MSG_ACK, Data: map[string]any{"error": "消息格式错误"}}
// 				continue
// 			}
// 			friendList, err := handle.(func(int, *gorm.DB) ([]model.FriendInfo, error))(reqMsg.UserID, db)
// 			resp := model.FriendListAck{
// 				Friends: friendList,
// 				Error:   "",
// 			}
// 			if err != nil {
// 				resp.Error = err.Error()
// 			}
// 			respMap, _ := structToMap(resp)
// 			channel <- model.Msg{MsgID: public.FRIEND_LIST_MSG_ACK, Data: respMap}
// 		case public.ADD_FRIEND_MSG:
// 			var reqMsg model.AddFriendReq
// 			if err := mapToStruct(req.Data, &reqMsg); err != nil {
// 				channel <- model.Msg{MsgID: public.ADD_FRIEND_MSG_ACK, Data: map[string]any{"error": "消息格式错误"}}
// 				continue
// 			}
// 			err := handle.(func(model.AddFriendReq, *gorm.DB) error)(reqMsg, db)
// 			if err != nil {
// 				channel <- model.Msg{MsgID: public.ADD_FRIEND_MSG_ACK, Data: map[string]any{"error": err.Error()}}
// 				continue
// 			}
// 			channel <- model.Msg{MsgID: public.ADD_FRIEND_MSG_ACK, Data: map[string]any{"error": ""}}
// 		case public.CREATE_GROUP_MSG:
// 			var reqMsg model.CreateGroupReq
// 			if err := mapToStruct(req.Data, &reqMsg); err != nil {
// 				channel <- model.Msg{MsgID: public.CREATE_GROUP_MSG_ACK, Data: map[string]any{"error": "消息格式错误"}}
// 				continue
// 			}
// 			group, err := handle.(func(model.CreateGroupReq, *gorm.DB) (model.Group, error))(reqMsg, db)
// 			if err != nil {
// 				channel <- model.Msg{MsgID: public.CREATE_GROUP_MSG_ACK, Data: map[string]any{"error": err.Error()}}
// 				continue
// 			}
// 			channel <- model.Msg{
// 				MsgID: public.CREATE_GROUP_MSG_ACK,
// 				Data: map[string]any{
// 					"group_id":   group.ID,
// 					"group_name": group.GroupName,
// 					"error":      "",
// 				},
// 			}
// 		case public.ADD_GROUP_MSG:
// 			var reqMsg model.AddGroupReq
// 			if err := mapToStruct(req.Data, &reqMsg); err != nil {
// 				channel <- model.Msg{MsgID: public.ADD_GROUP_MSG_ACK, Data: map[string]any{"error": "消息格式错误"}}
// 				continue
// 			}
// 			err := handle.(func(model.AddGroupReq, *gorm.DB) error)(reqMsg, db)
// 			if err != nil {
// 				channel <- model.Msg{MsgID: public.ADD_GROUP_MSG_ACK, Data: map[string]any{"error": err.Error()}}
// 				continue
// 			}
// 			channel <- model.Msg{MsgID: public.ADD_GROUP_MSG_ACK, Data: map[string]any{"error": ""}}
// 		case public.GROUP_CHAT_MSG:
// 			var groupMsg model.GroupChatMsg
// 			if err := mapToStruct(req.Data, &groupMsg); err != nil {
// 				channel <- model.Msg{MsgID: public.GROUP_CHAT_MSG_ACK, Data: map[string]any{"error": "消息格式错误"}}
// 				continue
// 			}
// 			err := handle.(func(model.GroupChatMsg, *map[int]chan model.Msg, *sync.Mutex, *gorm.DB) error)(groupMsg, &channelMap, &channelMapMutex, db)
// 			if err != nil {
// 				channel <- model.Msg{MsgID: public.GROUP_CHAT_MSG_ACK, Data: map[string]any{"error": err.Error()}}
// 				continue
// 			}
// 			channel <- model.Msg{MsgID: public.GROUP_CHAT_MSG_ACK, Data: map[string]any{"error": ""}}
// 		}
// 	}
// }

// func writeServer(conn net.Conn, db *gorm.DB, channel chan model.Msg, ctx context.Context) {
// 	defer conn.Close()
// 	for {
// 		select {
// 		case msg := <-channel:
// 			sendJsonMsg(&conn, msg)
// 		case <-ctx.Done():
// 			fmt.Println("写协程收到退出信号，正在退出...")
// 			return
// 		}
// 	}
// }

// func mapToStruct(data map[string]any, out any) error {
// 	bytes, err := json.Marshal(data)
// 	if err != nil {
// 		return err
// 	}
// 	return json.Unmarshal(bytes, out)
// }
