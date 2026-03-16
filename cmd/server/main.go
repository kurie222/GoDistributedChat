package main

import (
	"os"

	"github.com/kurie222/GoDistributedChat/internal/server"
)

func main() {
	if len(os.Args) == 3 {
		ip := os.Args[1]
		port := os.Args[2]
		server.Start(ip, port)
	} else {
		println("请提供IP地址和端口号，例如: go run main.go 127.0.0.1 6000")
	}
}
