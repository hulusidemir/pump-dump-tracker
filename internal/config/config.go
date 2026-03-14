package config

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	"gopkg.in/yaml.v3"
)

// Config is the root application configuration.
type Config struct {
	Telegram  TelegramConfig  `yaml:"telegram"`
	Trading   TradingConfig   `yaml:"trading"`
	Detection DetectionConfig `yaml:"detection"`
	WebSocket WSConfig        `yaml:"websocket"`
	Database  DatabaseConfig  `yaml:"database"`
	Dashboard DashboardConfig `yaml:"dashboard"`
}

type TelegramConfig struct {
	BotToken string `yaml:"bot_token"`
	ChatID   string `yaml:"chat_id"`
}

type TradingConfig struct {
	NotionalUSDT float64   `yaml:"notional_usdt"`
	TPLevels     []float64 `yaml:"tp_levels"`
	SLPct        float64   `yaml:"sl_pct"`
}

type DetectionConfig struct {
	ZScoreThreshold      float64 `yaml:"z_score_threshold"`
	BuyVolumeRatioMin    float64 `yaml:"buy_volume_ratio_min"`
	ImbalanceRatioMin    float64 `yaml:"imbalance_ratio_min"`
	RollingWindowSec     int     `yaml:"rolling_window_sec"`
	BaselineWindowSec    int     `yaml:"baseline_window_sec"`
	DualConfirmWindowMs  int64   `yaml:"dual_confirm_window_ms"`
}

type WSConfig struct {
	ReconnectBaseMs  int     `yaml:"reconnect_base_ms"`
	ReconnectMaxMs   int     `yaml:"reconnect_max_ms"`
	ReconnectJitter  float64 `yaml:"reconnect_jitter"`
	PingIntervalSec  int     `yaml:"ping_interval_sec"`
	ReadBufferSize   int     `yaml:"read_buffer_size"`
	WriteBufferSize  int     `yaml:"write_buffer_size"`
}

type DatabaseConfig struct {
	Path string `yaml:"path"`
}

type DashboardConfig struct {
	Enabled    bool   `yaml:"enabled"`
	ListenAddr string `yaml:"listen_addr"`
}

// Load reads config.yaml and applies environment variable overrides.
func Load(path string) (*Config, error) {
	data, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}

	cfg := &Config{}
	if err := yaml.Unmarshal(data, cfg); err != nil {
		return nil, fmt.Errorf("config: parse yaml: %w", err)
	}

	applyEnvOverrides(cfg)
	if err := validate(cfg); err != nil {
		return nil, err
	}
	return cfg, nil
}

func applyEnvOverrides(cfg *Config) {
	if v := os.Getenv("PDT_TELEGRAM_BOT_TOKEN"); v != "" {
		cfg.Telegram.BotToken = v
	}
	if v := os.Getenv("PDT_TELEGRAM_CHAT_ID"); v != "" {
		cfg.Telegram.ChatID = v
	}
	if v := os.Getenv("PDT_NOTIONAL_USDT"); v != "" {
		if f, err := strconv.ParseFloat(v, 64); err == nil {
			cfg.Trading.NotionalUSDT = f
		}
	}
	if v := os.Getenv("PDT_DATABASE_PATH"); v != "" {
		cfg.Database.Path = v
	}
	if v := os.Getenv("PDT_DASHBOARD_ADDR"); v != "" {
		cfg.Dashboard.ListenAddr = v
	}
}

func validate(cfg *Config) error {
	var errs []string
	if cfg.Trading.NotionalUSDT <= 0 {
		errs = append(errs, "trading.notional_usdt must be > 0")
	}
	if len(cfg.Trading.TPLevels) == 0 {
		errs = append(errs, "trading.tp_levels must have at least one entry")
	}
	if cfg.Trading.SLPct <= 0 {
		errs = append(errs, "trading.sl_pct must be > 0")
	}
	if cfg.Detection.ZScoreThreshold <= 0 {
		errs = append(errs, "detection.z_score_threshold must be > 0")
	}
	if cfg.Detection.BuyVolumeRatioMin <= 0 || cfg.Detection.BuyVolumeRatioMin >= 1 {
		errs = append(errs, "detection.buy_volume_ratio_min must be in (0, 1)")
	}
	if cfg.Detection.ImbalanceRatioMin <= 0 {
		errs = append(errs, "detection.imbalance_ratio_min must be > 0")
	}
	if cfg.WebSocket.ReconnectBaseMs <= 0 {
		cfg.WebSocket.ReconnectBaseMs = 500
	}
	if cfg.WebSocket.ReconnectMaxMs <= 0 {
		cfg.WebSocket.ReconnectMaxMs = 30000
	}
	if cfg.WebSocket.PingIntervalSec <= 0 {
		cfg.WebSocket.PingIntervalSec = 20
	}
	if cfg.Database.Path == "" {
		cfg.Database.Path = "./pdt.db"
	}
	if cfg.Dashboard.ListenAddr == "" {
		cfg.Dashboard.ListenAddr = ":8080"
	}
	if len(errs) > 0 {
		return fmt.Errorf("config validation failed:\n  %s", strings.Join(errs, "\n  "))
	}
	return nil
}
