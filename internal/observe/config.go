package observe

import (
	"strconv"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/config"
	"github.com/vislake/speed/pkg/core"
	"github.com/wangzw/merge-train/internal/problem"
)

// ModuleName is the module's name in the speed registry.
const ModuleName = "observe"

// ConfigNamespace is where the module's configuration items are mounted.
const ConfigNamespace = "observe"

const (
	schemaTrainEndpointItem  = "train-endpoint"
	schemaPageSizeItem       = "page-size"
	schemaReportWindowItem   = "report-window"
	schemaMetricsItem        = "metrics"
	schemaMetricsTimeoutItem = "metrics-timeout"

	trainEndpointKey  = ConfigNamespace + ".train-endpoint"
	pageSizeKey       = ConfigNamespace + ".page-size"
	reportWindowKey   = ConfigNamespace + ".report-window"
	metricsTimeoutKey = ConfigNamespace + ".metrics-timeout"

	minPageSize = 1
	maxPageSize = 1000

	minReportWindow = time.Hour
	maxReportWindow = 29 * 24 * time.Hour
)

// Config holds the decoded observe configuration.
type Config struct {
	// TrainEndpoint names the speed http endpoint carrying the train operations.
	TrainEndpoint string `config:"train-endpoint"`
	// PageSize is the maximum number of events in one change page.
	PageSize int `config:"page-size"`
	// ReportWindow is the default report window when since is omitted.
	ReportWindow time.Duration `config:"report-window"`
	// Metrics reports whether the metrics endpoint and collection are enabled.
	Metrics bool `config:"metrics"`
	// MetricsTimeout bounds one train dispatch during metrics collection.
	MetricsTimeout time.Duration `config:"metrics-timeout"`
}

func defaultConfig() Config {
	return Config{
		TrainEndpoint:  "api",
		PageSize:       200,
		ReportWindow:   24 * time.Hour,
		Metrics:        true,
		MetricsTimeout: 2 * time.Second,
	}
}

func schema() config.Schema {
	defaults := defaultConfig()
	return config.Schema{
		Namespace: ConfigNamespace,
		Mounts:    []config.Mount{{Value: &defaults}},
		Items: map[string]config.Item{
			schemaTrainEndpointItem: {
				Origins:     config.OriginPrimary,
				Description: "the speed http endpoint that serves the train operations",
			},
			schemaPageSizeItem: {
				Origins:     config.OriginPrimary,
				Description: "the maximum number of events returned in one change page",
			},
			schemaReportWindowItem: {
				Origins:     config.OriginPrimary,
				Description: "the default report window when since is omitted",
			},
			schemaMetricsItem: {
				Origins:     config.OriginPrimary,
				Description: "whether the metrics endpoint and collection are enabled",
			},
			schemaMetricsTimeoutItem: {
				Origins:     config.OriginPrimary,
				Description: "the timeout for one train dispatch during metrics collection",
			},
		},
	}
}

func readConfig(reg *core.Registry) (Config, error) {
	reader, err := core.Resolve[config.Reader](reg)
	if err != nil {
		return Config{}, err
	}
	cfg := defaultConfig()
	if err := reader.Decode(ConfigNamespace, &cfg); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

func (c Config) validate() error {
	if strings.TrimSpace(c.TrainEndpoint) == "" {
		return &problem.ConfigError{
			Key:    trainEndpointKey,
			Value:  c.TrainEndpoint,
			Detail: "must be non-empty",
		}
	}
	if c.PageSize < minPageSize || c.PageSize > maxPageSize {
		return &problem.ConfigError{
			Key:    pageSizeKey,
			Value:  strconv.Itoa(c.PageSize),
			Detail: "must be between 1 and 1000",
		}
	}
	if c.ReportWindow < minReportWindow || c.ReportWindow > maxReportWindow {
		return &problem.ConfigError{
			Key:    reportWindowKey,
			Value:  c.ReportWindow.String(),
			Detail: "must be between 1h and 29d",
		}
	}
	if c.MetricsTimeout <= 0 {
		return &problem.ConfigError{
			Key:    metricsTimeoutKey,
			Value:  c.MetricsTimeout.String(),
			Detail: "must be greater than 0",
		}
	}
	return nil
}
