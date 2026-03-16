package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/kurie222/GoDistributedChat/internal/app/auth"
	"github.com/kurie222/GoDistributedChat/internal/app/scheduler"
	"github.com/kurie222/GoDistributedChat/internal/config"
	mysqlInfra "github.com/kurie222/GoDistributedChat/internal/infra/mysql"
	redisInfra "github.com/kurie222/GoDistributedChat/internal/infra/redis"
)

func main() {
	gin.SetMode(gin.ReleaseMode)

	appCfg := config.LoadAppConfig()
	schedulerCfg := config.LoadSchedulerConfig()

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

	authSvc := auth.NewService(db, redisClient, time.Duration(appCfg.TokenTTLSeconds)*time.Second)
	svc := scheduler.NewService(schedulerCfg, authSvc, redisClient)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	go svc.StartCollector(ctx)

	engine := gin.New()
	engine.Use(gin.Recovery())
	svc.RegisterRoutes(engine)
	if err := engine.Run(schedulerCfg.ListenAddr); err != nil {
		log.Fatalf("scheduler exited: %v", err)
	}
}
