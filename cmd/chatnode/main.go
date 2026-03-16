package main

import (
	"context"
	"log"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/kurie222/GoDistributedChat/internal/app/auth"
	"github.com/kurie222/GoDistributedChat/internal/app/chat"
	"github.com/kurie222/GoDistributedChat/internal/config"
	mysqlInfra "github.com/kurie222/GoDistributedChat/internal/infra/mysql"
	"github.com/kurie222/GoDistributedChat/internal/infra/rabbitmq"
	redisInfra "github.com/kurie222/GoDistributedChat/internal/infra/redis"
	"github.com/kurie222/GoDistributedChat/internal/pkg/snowflake"
)

func main() {
	gin.SetMode(gin.ReleaseMode)

	appCfg := config.LoadAppConfig()
	nodeCfg := config.LoadChatNodeConfig()

	db, err := mysqlInfra.Connect(appCfg.MySQLDSN)
	if err != nil {
		log.Fatalf("connect mysql failed: %v", err)
	}
	if err := mysqlInfra.Migrate(db); err != nil {
		log.Fatalf("migrate failed: %v", err)
	}

	redisClient := redisInfra.New(appCfg.RedisAddr, appCfg.RedisPassword, appCfg.RedisDB)
	defer redisClient.Close()
	if err := redisClient.Ping(context.Background()); err != nil {
		log.Fatalf("connect redis failed: %v", err)
	}

	rabbitClient, err := rabbitmq.New(appCfg.RabbitURL, appCfg.RabbitExchange, appCfg.RabbitQueue)
	if err != nil {
		log.Fatalf("connect rabbitmq failed: %v", err)
	}
	defer rabbitClient.Close()

	idgen, err := snowflake.New(appCfg.SnowflakeNodeID)
	if err != nil {
		log.Fatalf("snowflake init failed: %v", err)
	}

	authSvc := auth.NewService(db, redisClient, time.Duration(appCfg.TokenTTLSeconds)*time.Second)
	chatSvc := chat.NewService(
		nodeCfg.NodeID,
		nodeCfg.WSPath,
		nodeCfg.InternalKey,
		nodeCfg.Peers,
		authSvc,
		db,
		redisClient,
		rabbitClient,
		idgen,
	)

	engine := gin.New()
	engine.Use(gin.Recovery())
	chatSvc.RegisterRoutes(engine)
	if err := engine.Run(nodeCfg.ListenAddr); err != nil {
		log.Fatalf("chatnode exited: %v", err)
	}
}
