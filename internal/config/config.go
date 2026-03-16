package config

import (
	"os"
	"strconv"
	"strings"
)

type Weights struct {
	Connection float64
	TPS        float64
	Queue      float64
	CPU        float64
}

type AppConfig struct {
	MySQLDSN        string
	RedisAddr       string
	RedisPassword   string
	RedisDB         int
	TokenTTLSeconds int
	RabbitURL       string
	RabbitExchange  string
	RabbitQueue     string
	SnowflakeNodeID int64
}

type SchedulerConfig struct {
	ListenAddr      string
	LoadIntervalSec int
	Nodes           map[string]string
	Weights         Weights
	WSPath          string
}

type ChatNodeConfig struct {
	NodeID      string
	ListenAddr  string
	Peers       map[string]string
	WSPath      string
	InternalKey string
}

type WriterConfig struct {
	BatchSize       int
	FlushIntervalMS int
}

func LoadAppConfig() AppConfig {
	return AppConfig{
		MySQLDSN:        getEnv("MYSQL_DSN", "root:123456@tcp(localhost:3306)/oj_sys?charset=utf8mb4&parseTime=True&loc=Local"),
		RedisAddr:       getEnv("REDIS_ADDR", "127.0.0.1:6379"),
		RedisPassword:   getEnv("REDIS_PASSWORD", ""),
		RedisDB:         getEnvInt("REDIS_DB", 0),
		TokenTTLSeconds: getEnvInt("TOKEN_TTL_SECONDS", 86400),
		RabbitURL:       getEnv("RABBITMQ_URL", "amqp://guest:guest@127.0.0.1:5672/"),
		RabbitExchange:  getEnv("RABBITMQ_EXCHANGE", "chat.events"),
		RabbitQueue:     getEnv("RABBITMQ_QUEUE", "chat.persist.queue"),
		SnowflakeNodeID: getEnvInt64("SNOWFLAKE_NODE_ID", 1),
	}
}

func LoadSchedulerConfig() SchedulerConfig {
	return SchedulerConfig{
		ListenAddr:      getEnv("SCHEDULER_ADDR", ":8080"),
		LoadIntervalSec: getEnvInt("SCHEDULER_LOAD_INTERVAL_SEC", 5),
		Nodes:           parseKVList(getEnv("CHAT_NODES", "node-1=http://127.0.0.1:8081")),
		Weights: Weights{
			Connection: getEnvFloat("LOAD_W_CONN", 0.35),
			TPS:        getEnvFloat("LOAD_W_TPS", 0.35),
			Queue:      getEnvFloat("LOAD_W_QUEUE", 0.2),
			CPU:        getEnvFloat("LOAD_W_CPU", 0.1),
		},
		WSPath: getEnv("WS_PATH", "/ws"),
	}
}

func LoadChatNodeConfig() ChatNodeConfig {
	nodeID := getEnv("CHAT_NODE_ID", "node-1")
	peers := parseKVList(getEnv("CHAT_PEERS", ""))
	delete(peers, nodeID)
	return ChatNodeConfig{
		NodeID:      nodeID,
		ListenAddr:  getEnv("CHAT_NODE_ADDR", ":8081"),
		Peers:       peers,
		WSPath:      getEnv("WS_PATH", "/ws"),
		InternalKey: getEnv("CHAT_INTERNAL_KEY", "internal-secret"),
	}
}

func LoadWriterConfig() WriterConfig {
	return WriterConfig{
		BatchSize:       getEnvInt("WRITER_BATCH_SIZE", 200),
		FlushIntervalMS: getEnvInt("WRITER_FLUSH_INTERVAL_MS", 200),
	}
}

func getEnv(key, fallback string) string {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	return v
}

func getEnvInt(key string, fallback int) int {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parsed, err := strconv.Atoi(v)
	if err != nil {
		return fallback
	}
	return parsed
}

func getEnvInt64(key string, fallback int64) int64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parsed, err := strconv.ParseInt(v, 10, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func getEnvFloat(key string, fallback float64) float64 {
	v := os.Getenv(key)
	if v == "" {
		return fallback
	}
	parsed, err := strconv.ParseFloat(v, 64)
	if err != nil {
		return fallback
	}
	return parsed
}

func parseKVList(raw string) map[string]string {
	result := make(map[string]string)
	if strings.TrimSpace(raw) == "" {
		return result
	}
	pairs := strings.Split(raw, ",")
	for _, pair := range pairs {
		part := strings.TrimSpace(pair)
		if part == "" {
			continue
		}
		kv := strings.SplitN(part, "=", 2)
		if len(kv) != 2 {
			continue
		}
		result[strings.TrimSpace(kv[0])] = strings.TrimSpace(kv[1])
	}
	return result
}
