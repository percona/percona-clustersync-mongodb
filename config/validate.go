package config

import (
	"net"
	"time"

	"github.com/dustin/go-humanize"

	"github.com/percona/percona-clustersync-mongodb/errors"
)

// DefaultServerPort is the default port for the PCSM HTTP server.
const DefaultServerPort = 2242

// DefaultGroup is the HA group name used when --group-name is not set.
const DefaultGroup = "default"

// Validate validates the Config for required fields and value ranges.
func Validate(cfg *Config) error {
	if cfg.HALeaseTTL != 0 && cfg.HALeaseTTL < LeaseTTL {
		return errors.Errorf("--ha-lease-ttl must be at least %s, got %s", LeaseTTL, cfg.HALeaseTTL)
	}

	port := cfg.Port
	if port == 0 {
		port = DefaultServerPort
	}

	if port <= 1024 || port > 65535 {
		return errors.New("port value is outside the supported range [1024 - 65535]")
	}

	_, _, err := net.SplitHostPort(cfg.ListenHost)
	if err == nil {
		return errors.New("listen-host must not include a port")
	}

	switch {
	case cfg.Source == "" && cfg.Target == "":
		return errors.New("source URI and target URI are empty")
	case cfg.Source == "":
		return errors.New("source URI is empty")
	case cfg.Target == "":
		return errors.New("target URI is empty")
	case cfg.Source == cfg.Target:
		return errors.New("source URI and target URI are identical")
	}

	return nil
}

// ValidateUsersAndRolesSyncInterval validates the time between users and
// roles sync passes. It allows 0 (default) or at least
// [MinUsersAndRolesSyncInterval].
func ValidateUsersAndRolesSyncInterval(interval time.Duration) error {
	if interval == 0 {
		return nil // 0 means default
	}

	if interval < MinUsersAndRolesSyncInterval {
		return errors.Errorf("usersAndRolesSyncInterval must be at least %s, got %s",
			MinUsersAndRolesSyncInterval, interval)
	}

	return nil
}

// ValidateCloneSegmentSize validates a clone segment size value in bytes.
// It allows 0 (auto) or values within [MinCloneSegmentSizeBytes, MaxCloneSegmentSizeBytes].
func ValidateCloneSegmentSize(sizeBytes uint64) error {
	if sizeBytes == 0 {
		return nil // 0 means auto
	}

	if sizeBytes < MinCloneSegmentSizeBytes {
		return errors.Errorf("cloneSegmentSize must be at least %s, got %s",
			humanize.IBytes(MinCloneSegmentSizeBytes),
			humanize.IBytes(sizeBytes))
	}

	if sizeBytes > MaxCloneSegmentSizeBytes {
		return errors.Errorf("cloneSegmentSize must be at most %s, got %s",
			humanize.IBytes(MaxCloneSegmentSizeBytes),
			humanize.IBytes(sizeBytes))
	}

	return nil
}

// ValidateCloneReadBatchSize validates a clone read batch size value in bytes.
// It allows 0 (auto) or values within [MinCloneReadBatchSizeBytes, MaxCloneReadBatchSizeBytes].
func ValidateCloneReadBatchSize(sizeBytes uint64) error {
	if sizeBytes == 0 {
		return nil // 0 means auto
	}

	if sizeBytes < uint64(MinCloneReadBatchSizeBytes) {
		return errors.Errorf("cloneReadBatchSize must be at least %s, got %s",
			humanize.IBytes(uint64(MinCloneReadBatchSizeBytes)),
			humanize.IBytes(sizeBytes))
	}

	if sizeBytes > uint64(MaxCloneReadBatchSizeBytes) {
		return errors.Errorf("cloneReadBatchSize must be at most %s, got %s",
			humanize.IBytes(uint64(MaxCloneReadBatchSizeBytes)),
			humanize.IBytes(sizeBytes))
	}

	return nil
}
