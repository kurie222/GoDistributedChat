package main

import (
	"context"
	"flag"
	"fmt"
	"log"
	"net/http"
	"os/signal"
	"syscall"
	"time"

	"github.com/kurie222/GoDistributedChat/internal/cache"
	"github.com/kurie222/GoDistributedChat/internal/config"
	grpcserver "github.com/kurie222/GoDistributedChat/internal/grpc"
	"github.com/kurie222/GoDistributedChat/internal/http/handler"
	"github.com/kurie222/GoDistributedChat/internal/http/router"
	"github.com/kurie222/GoDistributedChat/internal/mq"
	"github.com/kurie222/GoDistributedChat/internal/repo"
	"github.com/kurie222/GoDistributedChat/internal/service"
	"github.com/kurie222/GoDistributedChat/internal/store"
	"github.com/kurie222/GoDistributedChat/internal/ws"
)

func main() {
	cfgPath := flag.String("config", "configs/config.example.yaml", "config file path")
	flag.Parse()

	cfg, err := config.Load(*cfgPath)
	if err != nil {
		log.Fatalf("load config failed: %v", err)
	}

	db, err := store.NewMySQL(cfg.MySQL.DSN)
	if err != nil {
		log.Fatalf("connect mysql failed: %v", err)
	}

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	var cacheStore cache.Store
	if cfg.Redis.Enabled {
		rdb, err := store.NewRedis(rootCtx, cfg.Redis)
		if err != nil {
			log.Printf("redis disabled due to connect error: %v", err)
		} else {
			cacheStore = cache.NewRedisStore(rdb, cfg.Redis.KeyPrefix)
		}
	}

	userRepo := repo.NewUserRepository(db)
	msgRepo := repo.NewMessageRepository(db)
	hub := ws.NewHub()

	authSvc := service.NewAuthService(userRepo, cacheStore, cfg.JWT.Secret, cfg.JWT.ExpireHours)
	chatSvc := service.NewChatService(msgRepo, hub, cacheStore, nil)

	var producer mq.Producer
	if cfg.RocketMQ.Enabled {
		p, err := mq.NewProducer(cfg.RocketMQ)
		if err != nil {
			log.Printf("rocketmq producer init failed, fallback sync delivery: %v", err)
		} else {
			producer = p
			chatSvc = service.NewChatService(msgRepo, hub, cacheStore, producer)
		}
	}

	var consumer mq.Consumer
	if cfg.RocketMQ.Enabled {
		c, err := mq.NewConsumer(cfg.RocketMQ, chatSvc.OnConsume)
		if err != nil {
			log.Printf("rocketmq consumer init failed: %v", err)
		} else {
			consumer = c
			go func() {
				if err := consumer.Start(rootCtx); err != nil {
					log.Printf("rocketmq consumer stopped: %v", err)
				}
			}()
		}
	}

	authHandler := handler.NewAuthHandler(authSvc)
	chatHandler := handler.NewChatHandler(chatSvc)
	wsHandler := handler.NewWSHandler(hub, cacheStore)
	engine := router.New(router.Handlers{
		Auth: authHandler,
		Chat: chatHandler,
		WS:   wsHandler,
	}, cfg.JWT.Secret, cacheStore)

	httpSrv := &http.Server{
		Addr:    fmt.Sprintf("%s:%d", cfg.Server.Host, cfg.Server.Port),
		Handler: engine,
	}

	go func() {
		log.Printf("http server started at %s", httpSrv.Addr)
		if err := httpSrv.ListenAndServe(); err != nil && err != http.ErrServerClosed {
			log.Fatalf("http server error: %v", err)
		}
	}()

	if cfg.GRPC.Enabled {
		grpcSrv, err := grpcserver.New(cfg.GRPC)
		if err != nil {
			log.Printf("grpc disabled due to init error: %v", err)
		} else {
			go func() {
				if err := grpcSrv.Start(rootCtx); err != nil {
					log.Printf("grpc server stopped: %v", err)
				}
			}()
		}
	}

	<-rootCtx.Done()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_ = httpSrv.Shutdown(ctx)
	if producer != nil {
		_ = producer.Close()
	}
	if consumer != nil {
		_ = consumer.Close()
	}
}
