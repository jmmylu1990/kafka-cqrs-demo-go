package config

import (
	"fmt"

	"github.com/spf13/viper"
)

type Configuration struct {
	Server    ServerConfiguration    `mapstructure:"server"`
	MySQL     MySQLConfiguration     `mapstructure:"mysql"`
	Redis     RedisConfiguration     `mapstructure:"redis"`
	Log       LogConfiguration       `mapstructure:"log"`
	Kafka     KafkaConfiguration     `mapstructure:"kafka"`
	Dtm       DtmConfiguration       `mapstructure:"dtm"`
	Telemetry TelemetryConfiguration `mapstructure:"telemetry"`
	Scheduler SchedulerConfiguration `mapstructure:"scheduler"`
}

type SchedulerConfiguration struct {
	InstanceIndex int `mapstructure:"instanceIndex"`
	InstanceCount int `mapstructure:"instanceCount"`
	BatchSize     int `mapstructure:"batchSize"`
}

type TelemetryConfiguration struct {
	JaegerEndpoint string `mapstructure:"jaegerEndpoint"`
}

type DtmConfiguration struct {
	Server string `mapstructure:"server"`
}

type KafkaConfiguration struct {
	Brokers []string `mapstructure:"brokers"`
	Topic   string   `mapstructure:"topic"`
	GroupID string   `mapstructure:"groupId"`
}

type ServerConfiguration struct {
	Name string `mapstructure:"name"`
	Port int    `mapstructure:"port"`
}

type MySQLConfiguration struct {
	Host            string `mapstructure:"host"`
	Port            int    `mapstructure:"port"`
	User            string `mapstructure:"user"`
	Password        string `mapstructure:"password"`
	DBName          string `mapstructure:"dbname"`
	MaxOpenConns    int    `mapstructure:"maxOpenConns"`
	MaxIdleConns    int    `mapstructure:"maxIdleConns"`
	ConnMaxLifetime string `mapstructure:"connMaxLifetime"`
}

type RedisConfiguration struct {
	Host         string `mapstructure:"host"`
	Port         int    `mapstructure:"port"`
	Password     string `mapstructure:"password"`
	DB           int    `mapstructure:"db"`
	PoolSize     int    `mapstructure:"poolSize"`
	MinIdleConns int    `mapstructure:"minIdleConns"`
}

type LogConfiguration struct {
	Level    string `mapstructure:"level"`
	Filename string `mapstructure:"filename"`
}

// LoadConfiguration 從給定的檔案路徑載入組態設定
func LoadConfiguration(path string) (*Configuration, error) {
	v := viper.New()
	v.SetConfigFile(path)
	v.AutomaticEnv()

	if err := v.ReadInConfig(); err != nil {
		return nil, fmt.Errorf("failed to read configuration file: %w", err)
	}

	var config Configuration
	if err := v.Unmarshal(&config); err != nil {
		return nil, fmt.Errorf("failed to unmarshal configuration: %w", err)
	}

	return &config, nil
}
