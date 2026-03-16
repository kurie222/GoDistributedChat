package main

import (
	"context"
	"log"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/kurie222/GoDistributedChat/internal/app/writer"
	"github.com/kurie222/GoDistributedChat/internal/config"
	mysqlInfra "github.com/kurie222/GoDistributedChat/internal/infra/mysql"
	"github.com/kurie222/GoDistributedChat/internal/infra/rabbitmq"
)

func main() {
	appCfg := config.LoadAppConfig()
	writerCfg := config.LoadWriterConfig()

	db, err := mysqlInfra.Connect(appCfg.MySQLDSN)
	if err != nil {
		log.Fatalf("connect mysql failed: %v", err)
	}
	if err := mysqlInfra.Migrate(db); err != nil {
		log.Fatalf("migrate failed: %v", err)
	}

	rabbitClient, err := rabbitmq.New(appCfg.RabbitURL, appCfg.RabbitExchange, appCfg.RabbitQueue)
	if err != nil {
		log.Fatalf("connect rabbitmq failed: %v", err)
	}
	defer rabbitClient.Close()

	store := mysqlInfra.NewStore(db)
	svc := writer.NewService(
		store,
		rabbitClient,
		writerCfg.BatchSize,
		time.Duration(writerCfg.FlushIntervalMS)*time.Millisecond,
	)

	ctx, cancel := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer cancel()
	if err := svc.Run(ctx); err != nil {
		log.Fatalf("writer exited: %v", err)
	}
}
