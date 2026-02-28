package server

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"sync"

	"github.com/kurie222/GoDistributedChat/internal/public"
	"github.com/kurie222/GoDistributedChat/internal/server/model"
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
	fmt.Println("迁移成功")
}

func Start() {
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
	ln, err := net.Listen("tcp", ":6000")
	if err != nil {
		panic("connection error")
	}
	channelMap = make(map[int]chan model.Msg)
	safelyRunReadServer := func(conn net.Conn, ch chan model.Msg, done chan struct{}) {
		defer func() {
			if r := recover(); r != nil {
				fmt.Printf("读协程发生panic: %v\n", r)
			}
		}()
		readServer(conn, db, ch, done)
	}
	safelyRunWriteServer := func(conn net.Conn, ch chan model.Msg, done chan struct{}) {
		defer func() {
			if r := recover(); r != nil {
				fmt.Printf("写协程发生panic: %v\n", r)
			}
		}()
		writeServer(conn, db, ch, done)
	}
	defer ln.Close()
	for {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		channel := make(chan model.Msg, 50)
		done := make(chan struct{})
		go safelyRunReadServer(conn, channel, done)
		go safelyRunWriteServer(conn, channel, done)
	}
}

func sendJsonMsg(conn *net.Conn, msg model.Msg) {
	jsonData, _ := json.Marshal(msg)
	(*conn).Write(jsonData)
}

func readServer(conn net.Conn, db *gorm.DB, channel chan model.Msg, done chan struct{}) {
	// defer conn.Close()
	r := bufio.NewReader(conn)
	var nowUser model.User
	defer func() {
		if nowUser.ID != 0 {
			fmt.Printf("用户 %d 断开连接\n", nowUser.ID)
			logout(&nowUser, db)
		}
	}()
	for {
		msg, err := r.ReadBytes('\n')
		if err != nil {
			done <- struct{}{}
			return
		}
		fmt.Printf("收到消息: %s", string(msg))
		msg = bytes.TrimSpace(msg)
		var msgid public.MsgID
		jsonUnmarshalErr := json.Unmarshal(msg, &msgid)
		if jsonUnmarshalErr != nil {
			panic(jsonUnmarshalErr)
			// return
		}
		handle, ok := GetHandle(msgid)
		if !ok {
			fmt.Printf("未找到消息ID %d 的处理函数\n", msgid.MsgID)
			continue
		}
		switch msgid.MsgID {
		case public.REG_MSG:
			var user model.User
			jsonUnmarshalErr := json.Unmarshal(msg, &user)
			if jsonUnmarshalErr != nil {
				panic(jsonUnmarshalErr)
				// return
			}
			err := handle.(func(model.User, *gorm.DB) error)(user, db)
			if err != nil {
				fmt.Printf("注册失败: %v\n", err)
				errMsg := model.Msg{
					MsgID: public.REG_MSG_ACK,
					Data:  "注册失败: " + err.Error(),
				}
				channel <- errMsg
			} else {
				fmt.Println("注册成功: user_id =", user.ID)
				errMsg := model.Msg{
					MsgID: public.REG_MSG_ACK,
					Data:  "注册成功",
				}
				channel <- errMsg
			}
		case public.LOGIN_MSG:
			jsonUnmarshalErr := json.Unmarshal(msg, &nowUser)
			if jsonUnmarshalErr != nil {
				panic(jsonUnmarshalErr)
				// return
			}
			err := handle.(func(*model.User, *gorm.DB) error)(&nowUser, db)
			if err != nil {
				fmt.Printf("登录失败: %v\n", err)
				errMsg := model.Msg{
					MsgID: public.LOGIN_MSG_ACK,
					Data:  "登录失败: " + err.Error(),
				}
				channel <- errMsg
			} else {
				fmt.Println("登录成功: user_id =", nowUser.ID)
				errMsg := model.Msg{
					MsgID: public.LOGIN_MSG_ACK,
					Data:  "登录成功",
				}
				channelMapMutex.Lock()
				channelMap[nowUser.ID] = channel
				channelMapMutex.Unlock()
				channel <- errMsg
				offlineMsgs, err := getOfflineMsg(nowUser.ID, db)
				if err != nil {
					fmt.Printf("获取离线消息失败: %v\n", err)
				} else {
					for _, offlineMsg := range offlineMsgs {
						offlineData, _ := json.Marshal(offlineMsg)
						channel <- model.Msg{
							MsgID: public.ONE_CHAT_MSG,
							Data:  string(offlineData),
						}
					}
				}
			}
		case public.ONE_CHAT_MSG:
			var oneChatMsg model.OneChatMsg
			jsonUnmarshalErr := json.Unmarshal(msg, &oneChatMsg)
			if jsonUnmarshalErr != nil {
				fmt.Printf("消息格式错误: %v\n", jsonUnmarshalErr)
				panic(jsonUnmarshalErr)
			}
			err := handle.(func(model.OneChatMsg, *map[int]chan model.Msg, *sync.Mutex, *gorm.DB) error)(oneChatMsg, &channelMap, &channelMapMutex, db)
			if err != nil {
				fmt.Printf("处理点对点聊天消息失败: %v\n", err)
			}
		}

	}

}

func writeServer(conn net.Conn, db *gorm.DB, channel chan model.Msg, done chan struct{}) {
	defer conn.Close()
	// var msg model.Msg
	// end=false
	for {
		select {
		case msg := <-channel:
			sendJsonMsg(&conn, msg)
		case <-done:
			fmt.Println("写协程收到退出信号，正在退出...")
			close(channel)
			close(done)
			offlineMsgHandle, _ := GetHandle(public.MsgID{MsgID: public.OFFLINE_MSG})
			for msg := range channel {
				var oriMsg model.OneChatMsg
				json.Unmarshal([]byte(msg.Data), &oriMsg)
				offlineMsgHandle.(func(model.OneChatMsg, *gorm.DB) error)(oriMsg, db)
			}
			return
		}
	}
}
