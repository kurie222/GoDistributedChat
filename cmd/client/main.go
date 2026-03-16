package main

import (
	"bufio"
	"bytes"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/kurie222/GoDistributedChat/internal/public"
	"github.com/kurie222/GoDistributedChat/internal/public/model"
)

type client struct {
	conn     net.Conn
	mu       sync.Mutex
	waiters  map[int]chan model.Msg
	stopChan chan struct{}
}

func newClient(conn net.Conn) *client {
	return &client{
		conn:     conn,
		waiters:  make(map[int]chan model.Msg),
		stopChan: make(chan struct{}),
	}
}

func (c *client) registerWaiter(msgID int) chan model.Msg {
	c.mu.Lock()
	defer c.mu.Unlock()
	ch := make(chan model.Msg, 8)
	c.waiters[msgID] = ch
	return ch
}

func (c *client) unregisterWaiter(msgID int) {
	c.mu.Lock()
	defer c.mu.Unlock()
	delete(c.waiters, msgID)
}

func (c *client) dispatch(msg model.Msg) {
	c.mu.Lock()
	ch, ok := c.waiters[msg.MsgID]
	c.mu.Unlock()
	if ok {
		select {
		case ch <- msg:
		default:
			fmt.Printf("消息队列已满，丢弃 msgid=%d\n", msg.MsgID)
		}
		return
	}

	switch msg.MsgID {
	case public.ONE_CHAT_MSG:
		var chat model.OneChatMsg
		if err := mapToStruct(msg.Data, &chat); err != nil {
			fmt.Printf("收到点对点消息但解析失败: %v\n", err)
			return
		}
		if chat.FromUser != "" {
			fmt.Printf("\n[私聊] 来自 %s: %s\n", chat.FromUser, chat.Data)
		} else {
			fmt.Printf("\n[私聊] 来自 %d: %s\n", chat.FromUserID, chat.Data)
		}
	case public.GROUP_CHAT_MSG:
		var groupMsg model.GroupChatMsg
		if err := mapToStruct(msg.Data, &groupMsg); err != nil {
			fmt.Printf("收到群聊消息但解析失败: %v\n", err)
			return
		}
		if groupMsg.FromUser != "" {
			fmt.Printf("\n[群聊 %d] %s: %s\n", groupMsg.GroupID, groupMsg.FromUser, groupMsg.Data)
		} else {
			fmt.Printf("\n[群聊 %d] %d: %s\n", groupMsg.GroupID, groupMsg.FromUserID, groupMsg.Data)
		}
	default:
		fmt.Printf("收到未处理消息: msgid=%d, data=%v\n", msg.MsgID, msg.Data)
	}
}

func (c *client) readLoop() {
	r := bufio.NewReader(c.conn)
	for {
		select {
		case <-c.stopChan:
			return
		default:
		}
		replyBytes, err := r.ReadBytes('\n')
		if err != nil {
			fmt.Printf("连接读取失败: %v\n", err)
			return
		}
		reply := bytes.TrimSpace(replyBytes)
		var msg model.Msg
		if err := json.Unmarshal(reply, &msg); err != nil {
			fmt.Printf("收到非法消息: %v\n", err)
			continue
		}
		c.dispatch(msg)
	}
}

func (c *client) waitMsg(msgID int, timeout time.Duration) (model.Msg, error) {
	ch := c.registerWaiter(msgID)
	defer c.unregisterWaiter(msgID)
	select {
	case msg := <-ch:
		return msg, nil
	case <-time.After(timeout):
		return model.Msg{}, fmt.Errorf("等待消息超时: msgid=%d", msgID)
	}
}

func (c *client) waitAny(msgID1 int, msgID2 int, timeout time.Duration) (model.Msg, error) {
	ch1 := c.registerWaiter(msgID1)
	ch2 := c.registerWaiter(msgID2)
	defer c.unregisterWaiter(msgID1)
	defer c.unregisterWaiter(msgID2)
	select {
	case msg := <-ch1:
		return msg, nil
	case msg := <-ch2:
		return msg, nil
	case <-time.After(timeout):
		return model.Msg{}, fmt.Errorf("等待消息超时: msgid=%d/%d", msgID1, msgID2)
	}
}

func login(cli *client, nowUser *model.User) error {
	stdin := bufio.NewReader(os.Stdin)
	fmt.Println("请输入姓名:")
	nameBytes, _, _ := stdin.ReadLine()
	fmt.Println("请输入密码:")
	passwordBytes, _, _ := stdin.ReadLine()

	*nowUser = model.User{Username: string(nameBytes), Password: string(passwordBytes)}
	msg := model.Msg{MsgID: public.LOGIN_MSG, Data: map[string]any{"username": nowUser.Username, "password": nowUser.Password}}
	if err := sendMsg(cli.conn, msg); err != nil {
		return err
	}

	replyMsg, err := cli.waitMsg(public.LOGIN_MSG_ACK, 5*time.Second)
	if err != nil {
		return err
	}
	var loginReply model.LoginMsg
	if err := mapToStruct(replyMsg.Data, &loginReply); err != nil {
		return err
	}
	if loginReply.UserInfo.ID == 0 {
		return fmt.Errorf("登录失败: %s", loginReply.Error)
	}

	nowUser.ID = loginReply.UserInfo.ID
	nowUser.Password = loginReply.UserInfo.Password
	nowUser.State = loginReply.UserInfo.State
	nowUser.Username = loginReply.UserInfo.Username
	fmt.Printf("登录成功，欢迎 %s (id=%d)\n", nowUser.Username, nowUser.ID)

	if err := showFriendList(cli, *nowUser); err != nil {
		fmt.Println("获取好友列表失败:", err)
	}
	if err := pullOffline(cli, *nowUser); err != nil {
		fmt.Println("拉取离线消息失败:", err)
	}
	return nil
}

func register(cli *client) error {
	stdin := bufio.NewReader(os.Stdin)
	fmt.Println("请输入姓名:")
	nameBytes, _, _ := stdin.ReadLine()
	fmt.Println("请输入密码:")
	passwordBytes, _, _ := stdin.ReadLine()

	msg := model.Msg{MsgID: public.REG_MSG, Data: map[string]any{"username": string(nameBytes), "password": string(passwordBytes)}}
	if err := sendMsg(cli.conn, msg); err != nil {
		return err
	}
	ack, err := cli.waitMsg(public.REG_MSG_ACK, 5*time.Second)
	if err != nil {
		return err
	}
	var regReply model.RegMsg
	if err := mapToStruct(ack.Data, &regReply); err != nil {
		return err
	}
	if regReply.UserInfo.ID == 0 {
		return fmt.Errorf("注册失败: %s", regReply.Error)
	}
	fmt.Printf("注册成功，用户id=%d\n", regReply.UserInfo.ID)
	return nil
}

func oneChat(cli *client, nowUser model.User) error {
	if nowUser.ID == 0 || nowUser.State != "online" {
		return fmt.Errorf("请先登录后再发送消息")
	}

	stdin := bufio.NewReader(os.Stdin)
	fmt.Println("请输入对方id:")
	idBytes, _, _ := stdin.ReadLine()
	toUserID, err := strconv.Atoi(string(idBytes))
	if err != nil {
		return fmt.Errorf("id必须是数字")
	}
	fmt.Println("请输入内容:")
	msgBytes, _, _ := stdin.ReadLine()

	oneMsg := model.OneChatMsg{Data: string(msgBytes), FromUserID: nowUser.ID, FromUser: nowUser.Username, ToUserID: toUserID}
	outMsg := model.Msg{MsgID: public.ONE_CHAT_MSG, Data: map[string]any{"data": oneMsg.Data, "from_user_id": oneMsg.FromUserID, "from_user": oneMsg.FromUser, "to_user_id": oneMsg.ToUserID}}
	if err := sendMsg(cli.conn, outMsg); err != nil {
		return err
	}

	ack, err := cli.waitAny(public.ONE_CHAT_MSG_SUCCESS_ACK, public.ONE_CHAT_MSG_FAILED_ACK, 5*time.Second)
	if err != nil {
		return err
	}
	if ack.MsgID == public.ONE_CHAT_MSG_SUCCESS_ACK {
		fmt.Println("发送成功")
		return nil
	}
	return fmt.Errorf("发送失败: %s", getErrorFromData(ack.Data))
}

func addFriend(cli *client, nowUser model.User) error {
	if nowUser.ID == 0 || nowUser.State != "online" {
		return fmt.Errorf("请先登录")
	}
	stdin := bufio.NewReader(os.Stdin)
	fmt.Println("请输入要添加的好友id:")
	idBytes, _, _ := stdin.ReadLine()
	friendID, err := strconv.Atoi(string(idBytes))
	if err != nil {
		return fmt.Errorf("id必须是数字")
	}

	req := model.AddFriendReq{UserID: nowUser.ID, FriendID: friendID}
	data, _ := structToMap(req)
	if err := sendMsg(cli.conn, model.Msg{MsgID: public.ADD_FRIEND_MSG, Data: data}); err != nil {
		return err
	}
	ack, err := cli.waitMsg(public.ADD_FRIEND_MSG_ACK, 5*time.Second)
	if err != nil {
		return err
	}
	if msg := getErrorFromData(ack.Data); msg != "" {
		return errorsNew(msg)
	}
	fmt.Println("添加好友成功")
	return nil
}

func createGroup(cli *client, nowUser model.User) error {
	if nowUser.ID == 0 || nowUser.State != "online" {
		return fmt.Errorf("请先登录")
	}
	stdin := bufio.NewReader(os.Stdin)
	fmt.Println("请输入群名称:")
	nameBytes, _, _ := stdin.ReadLine()
	fmt.Println("请输入群描述:")
	descBytes, _, _ := stdin.ReadLine()

	req := model.CreateGroupReq{UserID: nowUser.ID, GroupName: string(nameBytes), GroupDesc: string(descBytes)}
	data, _ := structToMap(req)
	if err := sendMsg(cli.conn, model.Msg{MsgID: public.CREATE_GROUP_MSG, Data: data}); err != nil {
		return err
	}
	ack, err := cli.waitMsg(public.CREATE_GROUP_MSG_ACK, 5*time.Second)
	if err != nil {
		return err
	}
	if msg := getErrorFromData(ack.Data); msg != "" {
		return errorsNew(msg)
	}
	fmt.Printf("建群成功，群id=%v\n", ack.Data["group_id"])
	return nil
}

func addGroup(cli *client, nowUser model.User) error {
	if nowUser.ID == 0 || nowUser.State != "online" {
		return fmt.Errorf("请先登录")
	}
	stdin := bufio.NewReader(os.Stdin)
	fmt.Println("请输入要加入的群id:")
	idBytes, _, _ := stdin.ReadLine()
	groupID, err := strconv.Atoi(string(idBytes))
	if err != nil {
		return fmt.Errorf("群id必须是数字")
	}

	req := model.AddGroupReq{UserID: nowUser.ID, GroupID: groupID}
	data, _ := structToMap(req)
	if err := sendMsg(cli.conn, model.Msg{MsgID: public.ADD_GROUP_MSG, Data: data}); err != nil {
		return err
	}
	ack, err := cli.waitMsg(public.ADD_GROUP_MSG_ACK, 5*time.Second)
	if err != nil {
		return err
	}
	if msg := getErrorFromData(ack.Data); msg != "" {
		return errorsNew(msg)
	}
	fmt.Println("加群成功")
	return nil
}

func groupChat(cli *client, nowUser model.User) error {
	if nowUser.ID == 0 || nowUser.State != "online" {
		return fmt.Errorf("请先登录")
	}
	stdin := bufio.NewReader(os.Stdin)
	fmt.Println("请输入群id:")
	idBytes, _, _ := stdin.ReadLine()
	groupID, err := strconv.Atoi(string(idBytes))
	if err != nil {
		return fmt.Errorf("群id必须是数字")
	}
	fmt.Println("请输入群聊内容:")
	msgBytes, _, _ := stdin.ReadLine()

	payload := model.GroupChatMsg{GroupID: groupID, FromUserID: nowUser.ID, FromUser: nowUser.Username, Data: string(msgBytes)}
	data, _ := structToMap(payload)
	if err := sendMsg(cli.conn, model.Msg{MsgID: public.GROUP_CHAT_MSG, Data: data}); err != nil {
		return err
	}
	ack, err := cli.waitMsg(public.GROUP_CHAT_MSG_ACK, 5*time.Second)
	if err != nil {
		return err
	}
	if msg := getErrorFromData(ack.Data); msg != "" {
		return errorsNew(msg)
	}
	fmt.Println("群聊消息发送成功")
	return nil
}

func showFriendList(cli *client, nowUser model.User) error {
	req := model.FriendListReq{UserID: nowUser.ID}
	data, _ := structToMap(req)
	if err := sendMsg(cli.conn, model.Msg{MsgID: public.FRIEND_LIST_MSG, Data: data}); err != nil {
		return err
	}
	ack, err := cli.waitMsg(public.FRIEND_LIST_MSG_ACK, 5*time.Second)
	if err != nil {
		return err
	}

	var list model.FriendListAck
	if err := mapToStruct(ack.Data, &list); err != nil {
		return err
	}
	if list.Error != "" {
		return errorsNew(list.Error)
	}

	fmt.Println("好友列表:")
	if len(list.Friends) == 0 {
		fmt.Println("- 暂无好友")
		return nil
	}
	for _, f := range list.Friends {
		fmt.Printf("- id=%d, name=%s\n", f.ID, f.Username)
	}
	return nil
}

func pullOffline(cli *client, nowUser model.User) error {
	chatMsg := model.ChatMsg{MsgID: public.OFFLINE_MSG, UserInfo: nowUser}
	data := map[string]any{"msgid": chatMsg.MsgID, "userInfo": chatMsg.UserInfo}
	if err := sendMsg(cli.conn, model.Msg{MsgID: public.OFFLINE_MSG, Data: data}); err != nil {
		return err
	}

	ack, err := cli.waitMsg(public.OFFLINE_MSG_DONE_ACK, 5*time.Second)
	if err != nil {
		return err
	}
	if msg := getErrorFromData(ack.Data); msg != "" {
		return errorsNew(msg)
	}
	fmt.Println("离线消息拉取完成")
	return nil
}

func sendMsg(conn net.Conn, msg model.Msg) error {
	marshaledMsg, err := json.Marshal(msg)
	if err != nil {
		return err
	}
	marshaledMsg = append(marshaledMsg, '\n')
	_, err = conn.Write(marshaledMsg)
	return err
}

func mapToStruct(data map[string]any, out any) error {
	bytes, err := json.Marshal(data)
	if err != nil {
		return err
	}
	return json.Unmarshal(bytes, out)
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

func getErrorFromData(data map[string]any) string {
	if data == nil {
		return ""
	}
	if v, ok := data["error"]; ok {
		if s, ok := v.(string); ok {
			return s
		}
	}
	return ""
}

func errorsNew(msg string) error {
	return fmt.Errorf("%s", msg)
}

func main() {
	if len(os.Args) != 3 {
		println("请提供IP地址和端口号，例如: go run main.go 127.0.0.1 6000")
		return
	}
	link, err := net.Dial("tcp", os.Args[1]+":"+os.Args[2])
	if err != nil {
		panic(err)
	}
	cli := newClient(link)
	go cli.readLoop()

	nowUser := model.User{}
	for {
		fmt.Println("欢迎来到聊天客户端")
		fmt.Println("1:登录")
		fmt.Println("2:注册")
		fmt.Println("3:私聊")
		fmt.Println("4:加好友")
		fmt.Println("5:建群")
		fmt.Println("6:加群")
		fmt.Println("7:群聊")
		fmt.Println("8:查看好友列表")
		fmt.Println("9:拉取离线消息")
		var choice int
		fmt.Scanln(&choice)
		switch choice {
		case 1:
			if err := login(cli, &nowUser); err != nil {
				fmt.Println(err)
			}
		case 2:
			if err := register(cli); err != nil {
				fmt.Println(err)
			}
		case 3:
			if err := oneChat(cli, nowUser); err != nil {
				fmt.Println(err)
			}
		case 4:
			if err := addFriend(cli, nowUser); err != nil {
				fmt.Println(err)
			}
		case 5:
			if err := createGroup(cli, nowUser); err != nil {
				fmt.Println(err)
			}
		case 6:
			if err := addGroup(cli, nowUser); err != nil {
				fmt.Println(err)
			}
		case 7:
			if err := groupChat(cli, nowUser); err != nil {
				fmt.Println(err)
			}
		case 8:
			if err := showFriendList(cli, nowUser); err != nil {
				fmt.Println(err)
			}
		case 9:
			if err := pullOffline(cli, nowUser); err != nil {
				fmt.Println(err)
			}
		default:
			fmt.Println("无效的选择")
		}
	}
}
