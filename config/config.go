// Package config provides configuration management for PCSM using Viper.
package config

import (
	"context"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/dustin/go-humanize"
	"github.com/go-viper/mapstructure/v2"
	"github.com/spf13/cobra"
	"github.com/spf13/viper"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
)

// Config holds all PCSM configuration.
type Config struct {
	Port       int    `mapstructure:"port"`
	ListenHost string `mapstructure:"listen-host"`
	Source     string `mapstructure:"source"`
	Target     string `mapstructure:"target"`

	// GroupName is the active-standby HA group this instance joins. Advisory:
	// recorded and advertised for observability.
	GroupName string `mapstructure:"group-name"`

	// HALeaseTTL is how long the HA lease stays valid after a renewal. Zero
	// means LeaseTTL; Validate rejects anything else below it.
	HALeaseTTL time.Duration `mapstructure:"ha-lease-ttl"`

	Log LogConfig `mapstructure:",squash"`

	MongoDB MongoDBConfig `mapstructure:",squash"`

	UseCollectionBulkWrite bool `mapstructure:"use-collection-bulk-write"`

	// SyncUsersAndRoles enables the users and roles sync for a new run.
	SyncUsersAndRoles bool `mapstructure:"sync-users-and-roles"`
	// UsersAndRolesSyncInterval is the time between users and roles sync
	// passes. Zero means [UsersAndRolesSyncInterval].
	UsersAndRolesSyncInterval time.Duration `mapstructure:"users-and-roles-sync-interval"`

	// TargetWriteConcern is the data write concern `pcsm start` requests for a
	// new run. The server ignores it; a run without one uses majority.
	TargetWriteConcern string `mapstructure:"target-write-concern"`

	Repl  ReplConfig  `mapstructure:",squash"`
	Clone CloneConfig `mapstructure:",squash"`

	// hidden startup flags
	Start                      bool          `mapstructure:"start"`
	ResetState                 bool          `mapstructure:"reset-state"`
	PauseOnInitialSync         bool          `mapstructure:"pause-on-initial-sync"`
	RecoveryCheckpointInterval time.Duration `mapstructure:"recovery-checkpoint-interval"`
}

// LogConfig holds logging configuration.
type LogConfig struct {
	Level   string `mapstructure:"log-level"`
	JSON    bool   `mapstructure:"log-json"`
	NoColor bool   `mapstructure:"log-no-color"`
}

// MongoDBConfig holds MongoDB client configuration.
type MongoDBConfig struct {
	OperationTimeout  time.Duration `mapstructure:"mongodb-operation-timeout"`
	SourceCompressors []string      `mapstructure:"source-client-compressors"`
	TargetCompressors []string      `mapstructure:"target-client-compressors"`
}

// ReplConfig holds replication operation configuration.
type ReplConfig struct {
	// NumWorkers is the number of replication workers.
	// 0 means auto (defaults to runtime.NumCPU()).
	NumWorkers int `mapstructure:"repl-num-workers"`
	// ChangeStreamBatchSize is the batch size for MongoDB change streams.
	// 0 means auto (defaults to config.ChangeStreamBatchSize).
	ChangeStreamBatchSize int `mapstructure:"repl-change-stream-batch-size"`
	// EventQueueSize is the buffer size of the channel between the change stream
	// reader and the dispatcher.
	// Defaults to [ReplQueueSize].
	EventQueueSize int `mapstructure:"repl-event-queue-size"`
	// WorkerQueueSize is the per-worker routed event channel buffer size.
	// Defaults to [ReplQueueSize].
	WorkerQueueSize int `mapstructure:"repl-worker-queue-size"`
	// BulkOpsSize is the maximum number of operations per bulk write.
	// Defaults to [BulkOpsSize].
	BulkOpsSize int `mapstructure:"repl-bulk-ops-size"`
	// WorkerFlushInterval is the maximum interval between worker bulk write flushes.
	// Defaults to [WorkerFlushInterval].
	WorkerFlushInterval time.Duration `mapstructure:"repl-worker-flush-interval"`
	// WorkerBulkQueueSize is the number of pending bulks per worker.
	// Defaults to [WorkerBulkQueueSize].
	WorkerBulkQueueSize int `mapstructure:"repl-worker-bulk-queue-size"`
}

// CloneConfig holds clone operation configuration.
type CloneConfig struct {
	// NumParallelCollections is the number of collections to clone in parallel.
	// 0 means auto (calculated at runtime).
	NumParallelCollections int `mapstructure:"clone-num-parallel-collections"`
	// NumReadWorkers is the number of read workers during clone.
	// 0 means auto (calculated at runtime).
	NumReadWorkers int `mapstructure:"clone-num-read-workers"`
	// NumInsertWorkers is the number of insert workers during clone.
	// 0 means auto (calculated at runtime).
	NumInsertWorkers int `mapstructure:"clone-num-insert-workers"`
	// SegmentSize is the segment size for clone operations (e.g., "500MB", "1GiB").
	// Empty string means auto (calculated at runtime for each collection).
	SegmentSize string `mapstructure:"clone-segment-size"`
	// ReadBatchSize is the read batch size during clone (e.g., "16MiB", "100MB").
	// Empty string means auto (calculated at runtime for each collection).
	ReadBatchSize string `mapstructure:"clone-read-batch-size"`
	// SkipPresplit controls target chunk pre-splitting for sharded collections.
	// False (default) pre-splits on the target; true keeps the native chunk layout.
	SkipPresplit bool `mapstructure:"clone-skip-presplit"`
}

// Load initializes Viper and populates the provided Config.
func Load(cmd *cobra.Command, cfg *Config) error {
	viper.SetEnvPrefix("PCSM")
	viper.SetEnvKeyReplacer(strings.NewReplacer("-", "_"))
	viper.AutomaticEnv()

	if cmd.PersistentFlags() != nil {
		_ = viper.BindPFlags(cmd.PersistentFlags())
	}

	if cmd.Flags() != nil {
		_ = viper.BindPFlags(cmd.Flags())
	}

	bindEnvVars()

	err := viper.Unmarshal(cfg, viper.DecodeHook(
		mapstructure.ComposeDecodeHookFunc(
			mapstructure.StringToTimeDurationHookFunc(),
			mapstructure.StringToSliceHookFunc(","),
		),
	))
	if err != nil {
		return errors.Wrap(err, "unmarshal config")
	}

	cfg.MongoDB.SourceCompressors = filterCompressors(cfg.MongoDB.SourceCompressors)
	cfg.MongoDB.TargetCompressors = filterCompressors(cfg.MongoDB.TargetCompressors)

	if viper.GetBool("no-color") {
		cfg.Log.NoColor = true
	}

	return nil
}

// WarnDeprecatedEnvVars logs warnings for any deprecated environment variables that are set.
// Expects the logger to be initialized.
func WarnDeprecatedEnvVars(ctx context.Context) {
	deprecated := map[string]string{
		"PLM_MONGODB_CLI_OPERATION_TIMEOUT": "PCSM_MONGODB_OPERATION_TIMEOUT",
		"PCSM_NO_COLOR":                     "PCSM_LOG_NO_COLOR",
	}

	for old, replacement := range deprecated {
		if _, ok := os.LookupEnv(old); ok {
			log.Ctx(ctx).Warnf(
				"Environment variable %s is deprecated; use %s instead",
				old, replacement,
			)
		}
	}
}

func bindEnvVars() {
	_ = viper.BindEnv("port", "PCSM_PORT")
	_ = viper.BindEnv("listen-host", "PCSM_LISTEN_HOST")

	_ = viper.BindEnv("source", "PCSM_SOURCE_URI")
	_ = viper.BindEnv("target", "PCSM_TARGET_URI")

	_ = viper.BindEnv("group-name", "PCSM_GROUP_NAME")
	_ = viper.BindEnv("ha-lease-ttl", "PCSM_HA_LEASE_TTL")

	_ = viper.BindEnv("log-level", "PCSM_LOG_LEVEL")
	_ = viper.BindEnv("log-json", "PCSM_LOG_JSON")
	_ = viper.BindEnv(
		"log-no-color",
		"PCSM_LOG_NO_COLOR",
		"PCSM_NO_COLOR", // deprecated
	)

	_ = viper.BindEnv(
		"mongodb-operation-timeout",
		"PCSM_MONGODB_OPERATION_TIMEOUT",
		"PLM_MONGODB_CLI_OPERATION_TIMEOUT", // deprecated
	)

	_ = viper.BindEnv("recovery-checkpoint-interval", "PCSM_RECOVERY_CHECKPOINT_INTERVAL")

	_ = viper.BindEnv("use-collection-bulk-write", "PCSM_USE_COLLECTION_BULK_WRITE")
	_ = viper.BindEnv("target-write-concern", "PCSM_TARGET_WRITE_CONCERN")

	_ = viper.BindEnv("sync-users-and-roles", "PCSM_SYNC_USERS_AND_ROLES")
	_ = viper.BindEnv("users-and-roles-sync-interval", "PCSM_USERS_AND_ROLES_SYNC_INTERVAL")

	_ = viper.BindEnv("repl-num-workers", "PCSM_REPL_NUM_WORKERS")
	_ = viper.BindEnv("repl-change-stream-batch-size", "PCSM_REPL_CHANGE_STREAM_BATCH_SIZE")
	_ = viper.BindEnv("repl-event-queue-size", "PCSM_REPL_EVENT_QUEUE_SIZE")
	_ = viper.BindEnv("repl-worker-queue-size", "PCSM_REPL_WORKER_QUEUE_SIZE")
	_ = viper.BindEnv("repl-bulk-ops-size", "PCSM_REPL_BULK_OPS_SIZE")
	_ = viper.BindEnv("repl-worker-flush-interval", "PCSM_REPL_WORKER_FLUSH_INTERVAL")
	_ = viper.BindEnv("repl-worker-bulk-queue-size", "PCSM_REPL_WORKER_BULK_QUEUE_SIZE")

	_ = viper.BindEnv("source-client-compressors", "PCSM_SOURCE_CLIENT_COMPRESSORS")
	_ = viper.BindEnv("target-client-compressors", "PCSM_TARGET_CLIENT_COMPRESSORS")

	_ = viper.BindEnv("clone-num-parallel-collections", "PCSM_CLONE_NUM_PARALLEL_COLLECTIONS")
	_ = viper.BindEnv("clone-num-read-workers", "PCSM_CLONE_NUM_READ_WORKERS")
	_ = viper.BindEnv("clone-num-insert-workers", "PCSM_CLONE_NUM_INSERT_WORKERS")
	_ = viper.BindEnv("clone-segment-size", "PCSM_CLONE_SEGMENT_SIZE")
	_ = viper.BindEnv("clone-read-batch-size", "PCSM_CLONE_READ_BATCH_SIZE")
	_ = viper.BindEnv("clone-skip-presplit", "PCSM_CLONE_SKIP_PRESPLIT")
}

//nolint:gochecknoglobals
var allowedCompressors = []string{clientCompressorZstd, clientCompressorZlib, clientCompressorSnappy}

func filterCompressors(compressors []string) []string {
	if len(compressors) == 0 {
		return nil
	}

	filtered := make([]string, 0, len(allowedCompressors))

	for _, c := range compressors {
		c = strings.TrimSpace(c)
		if slices.Contains(allowedCompressors, c) && !slices.Contains(filtered, c) {
			filtered = append(filtered, c)
		}
	}

	return filtered
}

// ParseAndValidateCloneSegmentSize parses a byte size string and validates it.
// It allows 0 (auto) or values within [MinCloneSegmentSizeBytes, MaxCloneSegmentSizeBytes].
func ParseAndValidateCloneSegmentSize(value string) (int64, error) {
	sizeBytes, err := humanize.ParseBytes(value)
	if err != nil {
		return 0, errors.Wrapf(err, "invalid cloneSegmentSize value: %s", value)
	}

	err = ValidateCloneSegmentSize(sizeBytes)
	if err != nil {
		return 0, err
	}

	return int64(min(sizeBytes, math.MaxInt64)), nil //nolint:gosec
}

// ParseAndValidateCloneReadBatchSize parses a byte size string and validates it.
// It allows 0 (auto) or values within [[MinCloneReadBatchSizeBytes], [MaxCloneReadBatchSizeBytes]].
func ParseAndValidateCloneReadBatchSize(value string) (int32, error) {
	sizeBytes, err := humanize.ParseBytes(value)
	if err != nil {
		return 0, errors.Wrapf(err, "invalid cloneReadBatchSize value: %s", value)
	}

	err = ValidateCloneReadBatchSize(sizeBytes)
	if err != nil {
		return 0, err
	}

	return int32(min(sizeBytes, math.MaxInt32)), nil //nolint:gosec
}
