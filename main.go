package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/pprof"
	"os"
	"os/signal"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"
	"unicode"
	"unicode/utf16"
	"unicode/utf8"

	"github.com/dustin/go-humanize"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"
	"github.com/rs/zerolog"
	"github.com/spf13/cobra"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/ha"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/mdb"
	"github.com/percona/percona-clustersync-mongodb/metrics"
	"github.com/percona/percona-clustersync-mongodb/pcsm"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/pcsm/clone"
	"github.com/percona/percona-clustersync-mongodb/pcsm/repl"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// Constants for server configuration.
const (
	ServerReadTimeout       = 30 * time.Second
	ServerReadHeaderTimeout = 3 * time.Second
	MaxRequestSize          = humanize.MiByte
	ServerResponseTimeout   = 5 * time.Second
)

const mongoDBOperationTimeoutHelp = "Timeout for MongoDB operations (e.g., 30s, 5m)"

//nolint:gochecknoglobals // The build sets these with -ldflags -X, which needs variables.
var (
	Version   = "v1.2.0"
	Platform  = ""
	GitCommit = ""
	GitBranch = ""
	BuildTime = ""
)

func main() {
	rootCmd := newRootCmd()

	err := rootCmd.Execute()
	if err != nil {
		zerolog.Ctx(context.Background()).Fatal().Err(err).Msg("")
	}
}

func newRootCmd() *cobra.Command {
	cfg := &config.Config{}

	rootCmd := &cobra.Command{
		Use:   "pcsm",
		Short: "Percona ClusterSync for MongoDB: replicates one MongoDB cluster into another",

		SilenceUsage: true,

		PersistentPreRunE: func(cmd *cobra.Command, _ []string) error {
			return initCommand(cmd, cfg)
		},

		RunE: func(cmd *cobra.Command, _ []string) error {
			return runRoot(cmd, cfg)
		},
	}

	addRootFlags(rootCmd)

	rootCmd.AddCommand(
		newVersionCmd(),
		newStatusCmd(cfg),
		newStartCmd(cfg),
		newFinalizeCmd(cfg),
		newPauseCmd(cfg),
		newResumeCmd(cfg),
		newResetCmd(cfg),
	)

	return rootCmd
}

// initCommand loads the configuration and sets up logging for cmd.
func initCommand(cmd *cobra.Command, cfg *config.Config) error {
	err := config.Load(cmd, cfg)
	if err != nil {
		return errors.Wrap(err, "load config")
	}

	logLevel, err := zerolog.ParseLevel(cfg.Log.Level)
	if err != nil {
		logLevel = zerolog.InfoLevel
	}

	logOutput := os.Stdout
	// subcommands log to stderr
	if cmd.HasParent() {
		logOutput = os.Stderr
	}

	lg := log.InitGlobals(logLevel, cfg.Log.JSON, cfg.Log.NoColor, logOutput)
	ctx := lg.WithContext(context.Background())
	cmd.SetContext(ctx)

	config.WarnDeprecatedEnvVars(ctx)

	return nil
}

func runRoot(cmd *cobra.Command, cfg *config.Config) error {
	err := config.Validate(cfg)
	if err != nil {
		return errors.Wrap(err, "validate config")
	}

	if cfg.ResetState {
		err = resetState(cmd.Context(), cfg)
		if err != nil {
			return err
		}

		log.New("cli").Info("State has been reset")
	}

	log.Ctx(cmd.Context()).Info("Percona ClusterSync for MongoDB " + buildVersion())

	return runServer(cfg)
}

// runServer starts the HTTP server with the provided configuration.
func runServer(cfg *config.Config) error {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	srv, err := createServer(ctx, cfg)
	if err != nil {
		return errors.Wrap(err, "new server")
	}

	go func() {
		<-ctx.Done()

		err := util.CtxWithTimeout(context.WithoutCancel(ctx), config.DisconnectTimeout, srv.Close)
		if err != nil {
			log.New("server").Error(err, "Close server")
		}

		os.Exit(0)
	}()

	port := cfg.Port
	if port == 0 {
		port = config.DefaultServerPort
	}

	host := cfg.ListenHost
	if host == "" {
		host = "localhost"
	}

	addr := net.JoinHostPort(host, strconv.Itoa(port))
	httpServer := http.Server{
		Addr:    addr,
		Handler: srv.Handler(),

		ReadTimeout:       ServerReadTimeout,
		ReadHeaderTimeout: ServerReadHeaderTimeout,
	}

	log.Ctx(ctx).Info("Starting HTTP server at http://" + addr)

	return httpServer.ListenAndServe() //nolint:wrapcheck // The error names the address; main logs it.
}

// createServer creates a new server with the given options.
//
// Source and target connections are established eagerly, before the HA role is
// known, so an unreachable source or incompatible version fails at boot rather
// than on the PCSM failover path, and becoming ACTIVE stays low-latency. A STANDBY's idle
// source connection carries only driver monitoring traffic.
func createServer(ctx context.Context, cfg *config.Config) (*server, error) {
	source, err := connectCluster(ctx, cfg, "source", cfg.Source)
	if err != nil {
		return nil, err
	}

	defer func() {
		if err != nil {
			source.disconnect(ctx)
		}
	}()

	target, err := connectCluster(ctx, cfg, "target", cfg.Target)
	if err != nil {
		return nil, err
	}

	defer func() {
		if err != nil {
			target.disconnect(ctx)
		}
	}()

	err = checkClustersCompat(ctx, source, target)
	if err != nil {
		return nil, err
	}

	instance, err := joinGroup(ctx, cfg, target.client)
	if err != nil {
		return nil, err
	}

	s := &server{
		cfg:            cfg,
		sourceCluster:  source.client,
		targetCluster:  target.client,
		sourceVersion:  source.version,
		sourceIsMongos: source.isMongos,
		targetIsMongos: target.isMongos,
		instance:       instance,
		promRegistry:   newMetricsRegistry(instance),
	}

	// Settle holding before the HTTP server serves any request; see
	// FirstLeaseTick. A won lease opens the first tenure.
	s.instance.FirstLeaseTick(ctx, s.holdingObserver(ctx))

	s.logInitialRole()

	go s.instance.RunLease(ctx, s.holdingObserver(ctx))

	return s, nil
}

// connectCluster connects to the cluster at uri and identifies it. The caller
// disconnects it.
func connectCluster(ctx context.Context, cfg *config.Config, side, uri string) (*cluster, error) {
	client, err := mdb.Connect(ctx, uri, cfg)
	if err != nil {
		return nil, errors.Wrapf(err, "connect to %s cluster", side)
	}

	c := &cluster{side: side, client: client}

	err = c.identify(ctx)
	if err != nil {
		c.disconnect(ctx)

		return nil, err
	}

	cs, _ := connstring.Parse(uri)
	log.Ctx(ctx).Infof("Connected to %s cluster [%s]: %s://%s",
		side, c.version.FullString(), cs.Scheme, strings.Join(cs.Hosts, ","))

	return c, nil
}

// checkClustersCompat reports why a migration from source to target is not
// supported between their versions and FCVs.
func checkClustersCompat(ctx context.Context, source, target *cluster) error {
	lg := log.Ctx(ctx)

	crossVersion, err := mdb.CheckVersionCompat(source.version, target.version)
	if err != nil {
		return errors.Wrap(err, "version check")
	}

	if crossVersion {
		lg.Infof("Cross-version migration: source %s → target %s", source.version, target.version)
	}

	sourceFCV, err := mdb.GetFCV(ctx, source.client, source.isMongos)
	if err != nil {
		return errors.Wrap(err, "source FCV")
	}

	targetFCV, err := mdb.GetFCV(ctx, target.client, target.isMongos)
	if err != nil {
		return errors.Wrap(err, "target FCV")
	}

	err = mdb.CheckFCVCompat(sourceFCV, targetFCV)
	if err != nil {
		return errors.Wrap(err, "FCV check")
	}

	lg.Infof("FCV: source %s, target %s", sourceFCV, targetFCV)

	if sourceFCV.Compare(targetFCV) < 0 {
		lg.Warnf("Source FCV %[1]s is lower than target FCV %[2]s: a migration in the other "+
			"direction (target to source) will not be possible unless the source FCV is raised to %[2]s",
			sourceFCV, targetFCV)
	}

	return nil
}

// joinGroup registers this instance in its PCSM group on the target, unless an
// instance of a version without groups is live there.
func joinGroup(ctx context.Context, cfg *config.Config, target *mongo.Client) (*ha.Instance, error) {
	err := checkNoLegacyInstance(ctx, target)
	if err != nil {
		return nil, err
	}

	instance, err := ha.JoinGroup(ctx, target, ha.InstanceOptions{
		Group:       cmp.Or(cfg.GroupName, config.DefaultGroup),
		LeaseTTL:    cfg.HALeaseTTL,
		Port:        cfg.Port,
		PCSMVersion: buildVersion(),
	})
	if err != nil {
		return nil, errors.Wrap(err, "join PCSM group")
	}

	log.Ctx(ctx).Infof("Config: HALeaseTTL: %s", instance.LeaseTTL())

	return instance, nil
}

var errLegacyInstance = errors.New(
	"live pre-0.10.0 PCSM instance detected on target cluster; " +
		"stop it and run 'pcsm reset' before upgrading",
)

// checkNoLegacyInstance detects a live pre-0.10.0 PCSM instance on the target.
// Pre-0.10 writers do not enforce the checkpoint fence.
func checkNoLegacyInstance(ctx context.Context, target *mongo.Client) error {
	var doc struct {
		Time int64 `bson:"time"`
	}

	err := target.Database(config.PCSMDatabase).
		Collection(config.LegacyHeartbeatCollection).
		FindOne(ctx, bson.D{{"_id", "pcsm"}}).
		Decode(&doc)

	switch {
	case err == nil:
		if time.Since(time.Unix(doc.Time, 0)) < config.StaleHeartbeatDuration {
			return errLegacyInstance
		}

		return nil

	case errors.Is(err, mongo.ErrNoDocuments):
		return nil

	default:
		return errors.Wrap(err, "check legacy heartbeat")
	}
}

// newMetricsRegistry registers the metrics, publishes the HA identity and seeds
// the role gauges so a STANDBY exports its state from the first scrape, before
// FirstLeaseTick settles the role.
func newMetricsRegistry(instance *ha.Instance) *prometheus.Registry {
	registry := prometheus.NewRegistry()
	metrics.Init(registry)

	metrics.SetHAInfo(instance.InstanceID(), instance.Group())
	role, term := instance.CurrentRole()
	metrics.SetHARoleAndTerm(role == ha.RoleActive, int64(term))

	return registry
}

func addRootFlags(rootCmd *cobra.Command) {
	// Persistent flags (available to all subcommands)
	rootCmd.PersistentFlags().String("log-level", "info", "Log level")
	rootCmd.PersistentFlags().Bool("log-json", false, "Output log in JSON format")
	rootCmd.PersistentFlags().Bool("log-no-color", false, "Disable log color")

	rootCmd.PersistentFlags().Bool("no-color", false, "")
	//nolint:errcheck // Fails only for an unregistered flag.
	rootCmd.PersistentFlags().MarkDeprecated("no-color", "use --log-no-color instead")

	rootCmd.PersistentFlags().Int("port", config.DefaultServerPort, "Port number")

	// Root command specific flags
	rootCmd.Flags().String("source", "", "MongoDB connection string for the source")
	rootCmd.Flags().String("target", "", "MongoDB connection string for the target")
	rootCmd.Flags().String("listen-host", "localhost", "Host to bind the HTTP server")
	rootCmd.Flags().String("mongodb-operation-timeout", config.DefaultMongoDBOperationTimeout.String(),
		mongoDBOperationTimeoutHelp)

	rootCmd.Flags().String("group-name", config.DefaultGroup,
		"PCSM group name, recorded and advertised for observability "+
			"(cross-group isolation is not yet enforced)")
	rootCmd.Flags().Duration("ha-lease-ttl", config.LeaseTTL,
		"How long the HA lease stays valid after a renewal. "+
			"The ACTIVE tolerates target outages up to this long before it steps down, "+
			"a STANDBY becomes ACTIVE after it. Set the same value on every instance.")

	rootCmd.Flags().StringSlice("source-client-compressors", nil,
		fmt.Sprintf("Compressors for the source MongoDB client (comma-separated: zstd,zlib,snappy; default: %s)",
			strings.Join(config.DefaultClientCompressors(), ",")))
	rootCmd.Flags().StringSlice("target-client-compressors", nil,
		fmt.Sprintf("Compressors for the target MongoDB client (comma-separated: zstd,zlib,snappy; default: %s)",
			strings.Join(config.DefaultClientCompressors(), ",")))

	rootCmd.Flags().Bool("reset-state", false, "")
	rootCmd.Flags().MarkHidden("reset-state") //nolint:errcheck // Fails only for an unregistered flag.

	rootCmd.Flags().Bool("pause-on-initial-sync", false, "")
	rootCmd.Flags().MarkHidden("pause-on-initial-sync") //nolint:errcheck // Fails only for an unregistered flag.

	// Recovery checkpoint interval: hidden, mainly for tests. 0 means default.
	rootCmd.Flags().Duration("recovery-checkpoint-interval", 0, "")
	rootCmd.Flags().MarkHidden("recovery-checkpoint-interval") //nolint:errcheck // Fails only for an unregistered flag.
}

func newVersionCmd() *cobra.Command {
	return &cobra.Command{
		Use:   "version",
		Short: "Print the version",
		Run: func(cmd *cobra.Command, _ []string) {
			info := fmt.Sprintf(
				"Version:   %s\nPlatform:  %s\nGitCommit: "+
					"%s\nGitBranch: %s\nBuildTime: %s\nGoVersion: %s",
				Version,
				Platform,
				GitCommit,
				GitBranch,
				BuildTime,
				runtime.Version(),
			)

			cmd.Println(info)
		},
	}
}

func newStatusCmd(cfg *config.Config) *cobra.Command {
	return &cobra.Command{
		Use:   "status",
		Short: "Get the status of the migration",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return NewClient(cfg.Port).Status(cmd.Context())
		},
	}
}

func newStartCmd(cfg *config.Config) *cobra.Command {
	// namespaceMappingArgs holds every --namespace-mapping occurrence as
	// typed. It is read directly: GetStringArray rebuilds the value from its
	// CSV form and returns no entries for a sole empty occurrence.
	var namespaceMappingArgs []string

	cmd := &cobra.Command{
		Use:   "start",
		Short: "Start a migration",
		// A value after a list flag is a separate argument: without this,
		// "--namespace-mapping a=b c=d" would start a migration that maps a only.
		Args: cobra.NoArgs,
		RunE: func(cmd *cobra.Command, _ []string) error {
			req, err := startRequestFromFlags(cmd, cfg, namespaceMappingArgs)
			if err != nil {
				return err
			}

			return NewClient(cfg.Port).Start(cmd.Context(), req)
		},
	}

	addStartFlags(cmd, &namespaceMappingArgs)
	addCloneTuningFlags(cmd)
	addReplTuningFlags(cmd)

	return cmd
}

// startRequestFromFlags builds the /start body from the command's flags and
// cfg. Values the server would refuse are refused before the request is sent.
func startRequestFromFlags(
	cmd *cobra.Command,
	cfg *config.Config,
	namespaceMappingArgs []string,
) (startRequest, error) {
	var req startRequest

	req.PauseOnInitialSync, _ = cmd.Flags().GetBool("pause-on-initial-sync")
	req.IncludeNamespaces, _ = cmd.Flags().GetStringSlice("include-namespaces")
	req.ExcludeNamespaces, _ = cmd.Flags().GetStringSlice("exclude-namespaces")

	if cmd.Flags().Changed("ns-collision-resolution") {
		req.NSCollisionResolution, _ = cmd.Flags().GetString("ns-collision-resolution")

		_, err := catalog.ParseCollisionResolution(req.NSCollisionResolution)
		if err != nil {
			return startRequest{}, errors.Wrap(err, "ns-collision-resolution")
		}
	}

	mapping, err := parseNamespaceMappingArgs(namespaceMappingArgs)
	if err != nil {
		return startRequest{}, err
	}
	req.NamespaceMapping = mapping

	if cmd.Flags().Changed("target-write-concern") || cfg.TargetWriteConcern != "majority" {
		_, err = config.ParseTargetWriteConcern(cfg.TargetWriteConcern)
		if err != nil {
			return startRequest{}, errors.Wrap(err, "invalid target write concern")
		}
		req.TargetWriteConcern = &cfg.TargetWriteConcern
	}

	err = req.setCloneTuning(&cfg.Clone, cmd.Flags().Changed("clone-skip-presplit"))
	if err != nil {
		return startRequest{}, err
	}

	req.setReplTuning(&cfg.Repl)
	req.UseCollectionBulkWrite = nonZero(cfg.UseCollectionBulkWrite)

	return req, nil
}

// parseNamespaceMappingArgs builds the mapping from the --namespace-mapping
// occurrences. Each occurrence is a comma-separated list of src=dst entries;
// a repeated source keeps its last target. An empty occurrence or entry is an
// error, never "no mapping". So is an entry that is not valid UTF-8: the
// request body would carry U+FFFD in place of its bytes, another name.
func parseNamespaceMappingArgs(args []string) (namespaceMapping, error) {
	var mapping namespaceMapping

	for _, arg := range args {
		for entry := range strings.SplitSeq(arg, ",") {
			src, dst, _ := strings.Cut(entry, "=")
			if src == "" || dst == "" || strings.Contains(dst, "=") || !utf8.ValidString(entry) {
				return nil, errors.Errorf("invalid --namespace-mapping entry %q: expected src=dst", entry)
			}

			if mapping == nil {
				mapping = make(namespaceMapping)
			}

			mapping[src] = dst
		}
	}

	return mapping, nil
}

func addStartFlags(cmd *cobra.Command, namespaceMappingArgs *[]string) {
	cmd.Flags().Bool("pause-on-initial-sync", false, "")
	cmd.Flags().String("target-write-concern", "majority",
		"Write concern for clone and change replication data writes (majority or a positive integer)")
	cmd.Flags().MarkHidden("pause-on-initial-sync") //nolint:errcheck // Fails only for an unregistered flag.

	cmd.Flags().StringSlice("include-namespaces", nil,
		"Namespaces to include in the migration (e.g. db1.collection1,db2.collection2)")
	cmd.Flags().StringSlice("exclude-namespaces", nil,
		"Namespaces to exclude from the migration (e.g. db3.collection3,db4.*)")
	cmd.Flags().String("ns-collision-resolution", string(catalog.CollisionFailDatabases),
		"What to do when the target already holds a namespace the migration is about to write into: "+
			"failDbs (fail on an existing database), failColls (fail on an existing collection or view), "+
			"dropDbs (drop the database) or dropColls (drop each collection before creating it)")
	// StringArray, not StringSlice: StringSlice turns an empty occurrence into
	// zero entries, which would start a migration without the mapping.
	cmd.Flags().StringArrayVar(namespaceMappingArgs, "namespace-mapping", nil,
		"Source databases to write into another target database, as src=dst "+
			"(e.g. db1=db1_copy,db2=db2_copy). Unlisted databases keep their name; "+
			"the namespace filters match source names. A name holding ',' or '=' "+
			"can only be mapped in the namespaceMapping field of the /start body")
}

func addCloneTuningFlags(cmd *cobra.Command) {
	cmd.Flags().Int("clone-num-parallel-collections", 0,
		"Number of collections to clone in parallel (0 = auto)")
	cmd.Flags().Int("clone-num-read-workers", 0,
		"Number of read workers during clone (0 = auto)")
	cmd.Flags().Int("clone-num-insert-workers", 0,
		"Number of insert workers during clone (0 = auto)")
	cmd.Flags().String("clone-segment-size", "",
		"Segment size for clone operations (e.g. \"500MB\", \"1GiB\"). Empty = auto.")

	cmd.Flags().String("clone-read-batch-size", "", "")
	cmd.Flags().MarkHidden("clone-read-batch-size") //nolint:errcheck // Fails only for an unregistered flag.
	cmd.Flags().Bool("clone-skip-presplit", false,
		"Skip chunk pre-splitting of sharded collections on the target (keeps the native chunk layout)")
}

func addReplTuningFlags(cmd *cobra.Command) {
	cmd.Flags().Int("repl-num-workers", 0,
		"Number of change replication workers (0 = auto)")
	cmd.Flags().Int("repl-change-stream-batch-size", 0,
		fmt.Sprintf("Change stream batch size for change replication (default: %d)",
			config.ChangeStreamBatchSize))
	cmd.Flags().Int("repl-event-queue-size", 0,
		fmt.Sprintf("Event queue size between change stream reader and dispatcher (default: %d)",
			config.ReplQueueSize))
	cmd.Flags().Int("repl-worker-queue-size", 0,
		fmt.Sprintf("Per-worker routed event queue size (default: %d)",
			config.ReplQueueSize))
	cmd.Flags().Int("repl-bulk-ops-size", 0,
		fmt.Sprintf("Maximum number of operations per bulk write (default: %d)",
			config.BulkOpsSize))
	cmd.Flags().String("repl-worker-flush-interval", "0s",
		fmt.Sprintf("Maximum interval between worker bulk write flushes (e.g., 1s, 500ms) (default: %s)",
			config.WorkerFlushInterval))
	cmd.Flags().Int("repl-worker-bulk-queue-size", 0,
		fmt.Sprintf("Number of pending bulks per worker for async writes (default: %d)",
			config.WorkerBulkQueueSize))

	cmd.Flags().Bool("use-collection-bulk-write", false,
		"Use collection-level bulk write instead of client bulk write")
}

func newFinalizeCmd(cfg *config.Config) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "finalize",
		Short: "Finalize the migration",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return NewClient(cfg.Port).Finalize(cmd.Context())
		},
	}

	return cmd
}

func newPauseCmd(cfg *config.Config) *cobra.Command {
	return &cobra.Command{
		Use:   "pause",
		Short: "Pause change replication",
		RunE: func(cmd *cobra.Command, _ []string) error {
			return NewClient(cfg.Port).Pause(cmd.Context())
		},
	}
}

func newResumeCmd(cfg *config.Config) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "resume",
		Short: "Resume change replication",
		RunE: func(cmd *cobra.Command, _ []string) error {
			fromFailure, _ := cmd.Flags().GetBool("from-failure")

			resumeOptions := resumeRequest{
				FromFailure: fromFailure,
			}

			return NewClient(cfg.Port).Resume(cmd.Context(), resumeOptions)
		},
	}

	cmd.Flags().Bool("from-failure", false, "Resume from failure")

	return cmd
}

func newResetCmd(cfg *config.Config) *cobra.Command {
	cmd := &cobra.Command{
		Use:   "reset",
		Short: "Clear the PCSM group's lease, checkpoint and instance state",
		// An argument the parent accepted would run the full reset in place of
		// a misspelled or removed partial one.
		Args: cobra.NoArgs,
		// Reset command has an override for the --target flag
		PersistentPreRunE: func(cmd *cobra.Command, args []string) error {
			err := cmd.Root().PersistentPreRunE(cmd, args)
			if err != nil {
				return errors.Wrap(err, "root pre-run")
			}

			if cfg.Target == "" {
				return errors.New("required flag --target not set")
			}

			return nil
		},
		RunE: func(cmd *cobra.Command, _ []string) error {
			err := resetState(cmd.Context(), cfg)
			if err != nil {
				return err
			}

			log.New("cli").Info("OK: reset all")

			return nil
		},
	}

	cmd.PersistentFlags().String("target", "", "MongoDB connection string for the target")
	cmd.PersistentFlags().String("mongodb-operation-timeout", config.DefaultMongoDBOperationTimeout.String(),
		mongoDBOperationTimeoutHelp)

	cmd.AddCommand(
		newResetRecoveryCmd(cfg),
		newResetInstancesCmd(cfg),
		newResetLeaseCmd(cfg),
	)

	return cmd
}

func newResetRecoveryCmd(cfg *config.Config) *cobra.Command {
	return &cobra.Command{
		Use:    "recovery",
		Hidden: true,
		Args:   cobra.NoArgs,
		Short:  "Delete the checkpoint only",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()

			target, err := mdb.Connect(ctx, cfg.Target, cfg)
			if err != nil {
				return errors.Wrap(err, "connect")
			}

			defer disconnectTarget(ctx, target)

			err = DeleteCheckpoint(ctx, target)
			if err != nil {
				return err
			}

			log.New("cli").Info("OK: reset recovery")

			return nil
		},
	}
}

func newResetInstancesCmd(cfg *config.Config) *cobra.Command {
	return &cobra.Command{
		Use: "instances",
		// members is the name this command had before instances: existing
		// automation must keep resetting instance state, not everything.
		Aliases: []string{"members"},
		Hidden:  true,
		Args:    cobra.NoArgs,
		Short:   "Reset HA instance state",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()

			target, err := mdb.Connect(ctx, cfg.Target, cfg)
			if err != nil {
				return errors.Wrap(err, "connect")
			}

			defer disconnectTarget(ctx, target)

			err = ha.DeleteInstances(ctx, target)
			if err != nil {
				return errors.Wrap(err, "delete instances")
			}

			log.New("cli").Info("OK: reset instances")

			return nil
		},
	}
}

func newResetLeaseCmd(cfg *config.Config) *cobra.Command {
	return &cobra.Command{
		Use:    "lease",
		Hidden: true,
		Args:   cobra.NoArgs,
		Short:  "Reset HA lease state",
		Long: "Delete the HA lease document only. Lease terms restart at 1, below the lease term of a " +
			"surviving checkpoint, so the next instance opens one fenced tenure per lease term until it " +
			"reaches the checkpoint's. Use 'pcsm reset' to reset the lease and checkpoint " +
			"together. Stop every instance before running either.",
		RunE: func(cmd *cobra.Command, _ []string) error {
			ctx := cmd.Context()

			target, err := mdb.Connect(ctx, cfg.Target, cfg)
			if err != nil {
				return errors.Wrap(err, "connect")
			}

			defer disconnectTarget(ctx, target)

			err = ha.DeleteLease(ctx, target)
			if err != nil {
				return errors.Wrap(err, "delete lease")
			}

			log.New("cli").Info("OK: reset lease")

			return nil
		},
	}
}

type server struct {
	// cfg holds the configuration.
	cfg *config.Config
	// sourceCluster is the MongoDB client for the source cluster.
	sourceCluster *mongo.Client
	// targetCluster is the MongoDB client for the target cluster.
	targetCluster *mongo.Client
	// sourceVersion and the topology flags build the pipeline of each ACTIVE
	// tenure; see openTenure.
	sourceVersion  mdb.ServerVersion
	sourceIsMongos bool
	targetIsMongos bool
	// instance maintains this instance's liveness document and runs the lease
	// loop whose holding reports drive the lifecycle; see observeHolding.
	instance *ha.Instance

	// promRegistry is the Prometheus registry for metrics.
	promRegistry *prometheus.Registry

	// mu serializes the lifecycle: holding reports, fenced checkpoints,
	// shutdown and request admission. It guards tenure, term and minTerm. The
	// advertised (role, term) lives in instance; read it via
	// instance.CurrentRole().
	mu sync.Mutex
	// tenure is the current ACTIVE tenure, nil while STANDBY.
	tenure *tenure
	// term is the last lease term this instance held; advertised with the role.
	term ha.LeaseTerm
	// minTerm is the lowest lease term a new tenure may open at: above every lease term a
	// tenure of this process ran at, so no two tenures ever write under one
	// lease term. Holding below it is advanced through the lease instead of acted
	// on.
	minTerm ha.LeaseTerm
}

// cluster is a connected source or target cluster and what it said about
// itself.
type cluster struct {
	side     string // "source" or "target"
	client   *mongo.Client
	version  mdb.ServerVersion
	isMongos bool
}

func (c *cluster) identify(ctx context.Context) error {
	version, err := mdb.Version(ctx, c.client)
	if err != nil {
		return errors.Wrapf(err, "%s version", c.side)
	}

	hello, err := mdb.SayHello(ctx, c.client)
	if err != nil {
		return errors.Wrapf(err, "%s hello", c.side)
	}

	if hello == nil {
		return errors.Errorf("%s hello response is nil", c.side)
	}

	c.version = version
	c.isMongos = hello.IsMongos()

	return nil
}

func (c *cluster) disconnect(ctx context.Context) {
	err := util.CtxWithTimeout(ctx, config.DisconnectTimeout, c.client.Disconnect)
	if err != nil {
		log.Ctx(ctx).Warnf("Disconnect %s cluster: %s", c.side, err)
	}
}

// logInitialRole logs the role settled at startup. The lifecycle only logs
// transitions, which never happen for an instance that starts and stays STANDBY.
func (s *server) logInitialRole() {
	role, term := s.instance.CurrentRole()
	lg := log.New("ha:role").With(log.Int64("term", int64(term)))

	if role == ha.RoleActive {
		lg.Info("Instance role: ACTIVE")

		return
	}

	lg.Info("Instance role: STANDBY")
}

// Close ends the ACTIVE tenure and joins its pipeline's work, releases the
// lease (so a STANDBY can become ACTIVE promptly), leaves the PCSM group, and
// closes the server connections. The tenure ends before the lease is released,
// so pipeline cancellation precedes lease release. A join cut short by ctx
// may leave cleanup running, and a command already on the wire may still apply.
func (s *server) Close(ctx context.Context) error {
	s.mu.Lock()
	s.endTenure(ctx, log.New("ha:role"))
	s.mu.Unlock()

	err0 := s.instance.Release(ctx)
	err1 := s.instance.Stop(ctx)
	err2 := s.sourceCluster.Disconnect(ctx)
	err3 := s.targetCluster.Disconnect(ctx)

	return errors.Join(err0, err1, err2, err3)
}

// Handler returns the HTTP handler for the server.
func (s *server) Handler() http.Handler {
	mux := http.NewServeMux()

	mux.HandleFunc("/status", s.HandleStatus)
	mux.HandleFunc("/start", s.HandleStart)
	mux.HandleFunc("/finalize", s.HandleFinalize)
	mux.HandleFunc("/pause", s.HandlePause)
	mux.HandleFunc("/resume", s.HandleResume)
	mux.Handle("/metrics", s.HandleMetrics())

	// pprof endpoints for profiling and debugging
	mux.HandleFunc("/debug/pprof/", pprof.Index)
	mux.HandleFunc("/debug/pprof/cmdline", pprof.Cmdline)
	mux.HandleFunc("/debug/pprof/profile", pprof.Profile)
	mux.HandleFunc("/debug/pprof/symbol", pprof.Symbol)
	mux.HandleFunc("/debug/pprof/trace", pprof.Trace)

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/metrics" {
			log.New("http").Trace(r.Method + " " + r.URL.String())
		} else {
			log.New("http").Info(r.Method + " " + r.URL.String())
		}
		mux.ServeHTTP(w, r)
	})
}

// HandleStatus handles the /status endpoint.
func (s *server) HandleStatus(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), ServerResponseTimeout)
	defer cancel()

	if r.Method != http.MethodGet {
		writeErrorStatus(w, http.StatusMethodNotAllowed)

		return
	}

	if r.ContentLength > MaxRequestSize {
		writeErrorStatus(w, http.StatusRequestEntityTooLarge)

		return
	}

	// Status is a read on the tenure's pipeline. A STANDBY has no meaningful
	// repl state.
	_, pipeline, ok := s.admit(ctx, w)
	if !ok {
		return
	}

	status := pipeline.Status(ctx)

	writeResponse(w, makeStatusResponse(s.buildEnvelope(ctx), status))
}

func makeStatusResponse(envelope *ResponseEnvelope, status *pcsm.Status) statusResponse {
	res := statusResponse{
		ResponseEnvelope: envelope,
		Ok:               status.Error == nil,
		State:            status.State,
	}

	if status.Error != nil {
		res.Err = status.Error.Error()
	}

	if status.State == pcsm.StateIdle {
		return res
	}

	res.PauseOnInitialSync = status.PauseOnInitialSync
	res.NSCollisionResolution = status.NSCollisionResolution
	res.NamespaceMapping = status.NamespaceMapping
	res.EventsRead = status.Repl.EventsRead
	res.EventsApplied = status.Repl.EventsApplied
	res.LagTimeSeconds = status.TotalLagTimeSeconds
	res.LastReplicatedTime = makeLastReplicatedTime(status.Repl.LastReplicatedTime)

	res.InitialSync = &statusInitialSyncResponse{
		Completed:      status.InitialSyncCompleted,
		LagTimeSeconds: status.InitialSyncLagTimeSeconds,

		CloneCompleted:          status.Clone.IsFinished(),
		EstimatedCloneSizeBytes: status.Clone.EstimatedTotalSizeBytes,
		ClonedSizeBytes:         status.Clone.CopiedSizeBytes,
	}

	res.Finalization = makeFinalizationResponse(status.FinalizeStatus)
	res.Info = statusInfo(status)

	return res
}

func makeLastReplicatedTime(ts bson.Timestamp) *lastReplicatedTime {
	if ts.IsZero() {
		return nil
	}

	return &lastReplicatedTime{
		TS:      fmt.Sprintf("%d.%d", ts.T, ts.I),
		ISODate: time.Unix(int64(ts.T), int64(ts.I)).UTC().Format(time.RFC3339),
	}
}

// makeFinalizationResponse translates a [pcsm.FinalizeStatus] into the wire format.
// Returns nil when fs is nil (no finalize has been triggered yet).
func makeFinalizationResponse(fs *pcsm.FinalizeStatus) *statusFinalizationResponse {
	if fs == nil {
		return nil
	}

	out := &statusFinalizationResponse{
		Completed: fs.Completed,
	}

	if !fs.StartedAt.IsZero() {
		t := fs.StartedAt
		out.StartedAt = &t
	}

	if !fs.CompletedAt.IsZero() {
		t := fs.CompletedAt
		out.CompletedAt = &t
	}

	if len(fs.UnsuccessfulIndexes) > 0 {
		out.UnsuccessfulIndexes = make([]unsuccessfulIndexResponse, 0, len(fs.UnsuccessfulIndexes))

		for _, idx := range fs.UnsuccessfulIndexes {
			out.UnsuccessfulIndexes = append(out.UnsuccessfulIndexes, unsuccessfulIndexResponse{
				Namespace:       idx.Namespace,
				TargetNamespace: idx.TargetNamespace,
				IndexName:       idx.Name,
				Type:            string(idx.Type),
				Keys:            indexKeysToJSON(idx.Keys),
				Reason:          idx.Reason,
			})
		}
	}

	return out
}

// indexKeysToJSON converts a bson.Raw index keys document into a JSON object,
// preserving field order for compound indexes.
//
// On any decoding or marshaling error the function returns nil so the field is
// omitted from the response via omitempty. A malformed key spec is not worth
// failing the entire /status response over: operators still get the namespace,
// index name and type, which are enough to identify the offending index.
func indexKeysToJSON(raw bson.Raw) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}

	var doc bson.D

	err := bson.Unmarshal(raw, &doc)
	if err != nil {
		return nil
	}

	var buf bytes.Buffer

	buf.WriteByte('{')

	for i, e := range doc {
		if i > 0 {
			buf.WriteByte(',')
		}

		k, err := json.Marshal(e.Key)
		if err != nil {
			return nil
		}

		buf.Write(k)
		buf.WriteByte(':')

		v, err := json.Marshal(e.Value)
		if err != nil {
			return nil
		}

		buf.Write(v)
	}

	buf.WriteByte('}')

	return buf.Bytes()
}

// statusInfo describes what the pipeline is doing, for the /status response.
func statusInfo(status *pcsm.Status) string {
	switch {
	case status.State == pcsm.StateRunning && !status.Clone.IsFinished():
		return "Initial Sync: Cloning Data"
	case status.State == pcsm.StateRunning && !status.InitialSyncCompleted:
		return "Initial Sync: Replicating Changes"
	case status.State == pcsm.StateRunning:
		return "Replicating Changes"
	case status.State == pcsm.StatePausing:
		return "Pausing Change Replication"
	case status.State == pcsm.StateFinalizing:
		return "Finalizing"
	case status.State == pcsm.StateFinalized:
		return "Finalized"
	case status.State == pcsm.StateFailed:
		return "Failed"
	}

	return ""
}

// HandleStart handles the /start endpoint.
func (s *server) HandleStart(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), ServerResponseTimeout)
	defer cancel()

	if r.Method != http.MethodPost {
		writeErrorStatus(w, http.StatusMethodNotAllowed)

		return
	}

	if r.ContentLength > MaxRequestSize {
		writeErrorStatus(w, http.StatusRequestEntityTooLarge)

		return
	}

	ctx, pipeline, ok := s.admit(ctx, w)
	if !ok {
		return
	}

	var params startRequest

	if r.ContentLength != 0 {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			writeErrorStatus(w, http.StatusInternalServerError)

			return
		}

		err = json.Unmarshal(data, &params)
		if err != nil {
			// The reason names what the body got wrong, such as a
			// namespaceMapping that isn't an object of strings.
			http.Error(w,
				http.StatusText(http.StatusBadRequest)+": "+err.Error(),
				http.StatusBadRequest)

			return
		}
	}

	options, err := resolveStartOptions(s.cfg, params)
	if err != nil {
		writeResponse(w, startResponse{ResponseEnvelope: s.buildEnvelope(ctx), Err: err.Error()})

		return
	}

	err = pipeline.Start(ctx, options)
	if err != nil {
		if s.refusedNotActive(ctx, w, err) {
			return
		}

		writeResponse(w, startResponse{ResponseEnvelope: s.buildEnvelope(ctx), Err: err.Error()})

		return
	}

	writeResponse(w, startResponse{ResponseEnvelope: s.buildEnvelope(ctx), Ok: true})
}

// resolveStartOptions resolves the start options from the HTTP request and config.
// Clone tuning options use config (env var) as defaults, CLI/HTTP params override.
func resolveStartOptions(cfg *config.Config, params startRequest) (*pcsm.StartOptions, error) {
	// Start with config-based options
	options, err := buildStartOptions(cfg)
	if err != nil {
		return nil, err
	}

	// HTTP params override config values
	options.PauseOnInitialSync = params.PauseOnInitialSync
	options.IncludeNamespaces = params.IncludeNamespaces
	options.ExcludeNamespaces = params.ExcludeNamespaces
	options.NamespaceMapping = params.NamespaceMapping

	options.NSCollisionResolution, err = catalog.ParseCollisionResolution(params.NSCollisionResolution)
	if err != nil {
		return nil, errors.Wrap(err, "nsCollisionResolution")
	}

	if params.TargetWriteConcern != nil {
		_, err = config.ParseTargetWriteConcern(*params.TargetWriteConcern)
		if err != nil {
			return nil, errors.Wrap(err, "invalid target write concern")
		}
		options.TargetWriteConcern = *params.TargetWriteConcern
	}

	err = overrideCloneOptions(&options.Clone, &params)
	if err != nil {
		return nil, err
	}

	err = overrideReplOptions(&options.Repl, &params)
	if err != nil {
		return nil, err
	}

	return options, nil
}

// buildStartOptions builds StartOptions from config, validating clone size options.
func buildStartOptions(cfg *config.Config) (*pcsm.StartOptions, error) {
	startOpts := &pcsm.StartOptions{
		PauseOnInitialSync: cfg.PauseOnInitialSync,
		Repl: repl.Options{
			UseCollectionBulkWrite: cfg.UseCollectionBulkWrite,
			NumWorkers:             cfg.Repl.NumWorkers,
			ChangeStreamBatchSize:  cfg.Repl.ChangeStreamBatchSize,
			EventQueueSize:         cfg.Repl.EventQueueSize,
			WorkerQueueSize:        cfg.Repl.WorkerQueueSize,
			BulkOpsSize:            cfg.Repl.BulkOpsSize,
			WorkerFlushInterval:    cfg.Repl.WorkerFlushInterval,
			WorkerBulkQueueSize:    cfg.Repl.WorkerBulkQueueSize,
		},
		Clone: clone.Options{
			Parallelism:   cfg.Clone.NumParallelCollections,
			ReadWorkers:   cfg.Clone.NumReadWorkers,
			InsertWorkers: cfg.Clone.NumInsertWorkers,
			SkipPresplit:  cfg.Clone.SkipPresplit,
		},
	}

	if cfg.Clone.SegmentSize != "" {
		segmentSize, err := config.ParseAndValidateCloneSegmentSize(cfg.Clone.SegmentSize)
		if err != nil {
			return nil, errors.Wrap(err, "invalid clone segment size")
		}
		startOpts.Clone.SegmentSizeBytes = segmentSize
	}

	if cfg.Clone.ReadBatchSize != "" {
		batchSize, err := config.ParseAndValidateCloneReadBatchSize(cfg.Clone.ReadBatchSize)
		if err != nil {
			return nil, errors.Wrap(err, "invalid clone read batch size")
		}
		startOpts.Clone.ReadBatchSizeBytes = batchSize
	}

	return startOpts, nil
}

// overrideCloneOptions sets the clone options params holds a value for. Sizes
// are validated again: they come from the request.
func overrideCloneOptions(options *clone.Options, params *startRequest) error {
	override(&options.Parallelism, params.CloneNumParallelCollections)
	override(&options.ReadWorkers, params.CloneNumReadWorkers)
	override(&options.InsertWorkers, params.CloneNumInsertWorkers)
	override(&options.SkipPresplit, params.CloneSkipPresplit)

	if params.CloneSegmentSize != nil {
		segmentSize, err := config.ParseAndValidateCloneSegmentSize(*params.CloneSegmentSize)
		if err != nil {
			return errors.Wrap(err, "invalid clone segment size")
		}
		options.SegmentSizeBytes = segmentSize
	}

	if params.CloneReadBatchSize != nil {
		batchSize, err := config.ParseAndValidateCloneReadBatchSize(*params.CloneReadBatchSize)
		if err != nil {
			return errors.Wrap(err, "invalid clone read batch size")
		}
		options.ReadBatchSizeBytes = batchSize
	}

	return nil
}

// overrideReplOptions sets the change replication options params holds a value for.
func overrideReplOptions(options *repl.Options, params *startRequest) error {
	override(&options.NumWorkers, params.ReplNumWorkers)
	override(&options.ChangeStreamBatchSize, params.ReplChangeStreamBatchSize)
	override(&options.EventQueueSize, params.ReplEventQueueSize)
	override(&options.WorkerQueueSize, params.ReplWorkerQueueSize)
	override(&options.BulkOpsSize, params.ReplBulkOpsSize)
	override(&options.WorkerBulkQueueSize, params.ReplWorkerBulkQueueSize)
	override(&options.UseCollectionBulkWrite, params.UseCollectionBulkWrite)

	if params.ReplWorkerFlushInterval != nil {
		interval, err := time.ParseDuration(*params.ReplWorkerFlushInterval)
		if err != nil {
			return errors.Wrapf(err, "invalid replWorkerFlushInterval value: %s", *params.ReplWorkerFlushInterval)
		}
		options.WorkerFlushInterval = interval
	}

	return nil
}

// HandleFinalize handles the /finalize endpoint.
func (s *server) HandleFinalize(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), ServerResponseTimeout)
	defer cancel()

	if r.Method != http.MethodPost {
		writeErrorStatus(w, http.StatusMethodNotAllowed)

		return
	}

	if r.ContentLength > MaxRequestSize {
		writeErrorStatus(w, http.StatusRequestEntityTooLarge)

		return
	}

	ctx, pipeline, ok := s.admit(ctx, w)
	if !ok {
		return
	}

	err := pipeline.Finalize(ctx)
	if err != nil {
		if s.refusedNotActive(ctx, w, err) {
			return
		}

		writeResponse(w, finalizeResponse{ResponseEnvelope: s.buildEnvelope(ctx), Err: err.Error()})

		return
	}

	writeResponse(w, finalizeResponse{ResponseEnvelope: s.buildEnvelope(ctx), Ok: true})
}

// HandlePause handles the /pause endpoint.
func (s *server) HandlePause(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), ServerResponseTimeout)
	defer cancel()

	if r.Method != http.MethodPost {
		writeErrorStatus(w, http.StatusMethodNotAllowed)

		return
	}

	if r.ContentLength > MaxRequestSize {
		writeErrorStatus(w, http.StatusRequestEntityTooLarge)

		return
	}

	_, pipeline, ok := s.admit(ctx, w)
	if !ok {
		return
	}

	err := pipeline.Pause(ctx)
	if err != nil {
		writeResponse(w, pauseResponse{ResponseEnvelope: s.buildEnvelope(ctx), Err: err.Error()})

		return
	}

	writeResponse(w, pauseResponse{ResponseEnvelope: s.buildEnvelope(ctx), Ok: true})
}

// HandleResume handles the /resume endpoint.
func (s *server) HandleResume(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), ServerResponseTimeout)
	defer cancel()

	if r.Method != http.MethodPost {
		writeErrorStatus(w, http.StatusMethodNotAllowed)

		return
	}

	if r.ContentLength > MaxRequestSize {
		writeErrorStatus(w, http.StatusRequestEntityTooLarge)

		return
	}

	ctx, pipeline, ok := s.admit(ctx, w)
	if !ok {
		return
	}

	var params resumeRequest

	if r.ContentLength != 0 {
		data, err := io.ReadAll(r.Body)
		if err != nil {
			writeErrorStatus(w, http.StatusInternalServerError)

			return
		}

		err = json.Unmarshal(data, &params)
		if err != nil {
			writeErrorStatus(w, http.StatusBadRequest)

			return
		}
	}

	options := &pcsm.ResumeOptions{
		ResumeFromFailure: params.FromFailure,
	}

	err := pipeline.Resume(ctx, *options)
	if err != nil {
		if s.refusedNotActive(ctx, w, err) {
			return
		}

		writeResponse(w, resumeResponse{ResponseEnvelope: s.buildEnvelope(ctx), Err: err.Error()})

		return
	}

	writeResponse(w, resumeResponse{ResponseEnvelope: s.buildEnvelope(ctx), Ok: true})
}

func (s *server) HandleMetrics() http.Handler {
	return promhttp.HandlerFor(s.promRegistry, promhttp.HandlerOpts{})
}

// admit binds a request to the current ACTIVE tenure and hands out its
// pipeline: work the request launches ends with the tenure and is refused
// once the tenure has ended. A tenure still restoring its pipeline admits the
// request once the restore is done, within the request's context, so a client
// that reached an instance that just became ACTIVE is served rather than bounced. With
// no tenure open for requests (STANDBY, or a tenure that has ended) it
// answers 409 not_active and reports false.
func (s *server) admit(ctx context.Context, w http.ResponseWriter) (context.Context, *pcsm.PCSM, bool) {
	s.mu.Lock()
	t := s.tenure
	s.mu.Unlock()

	if t != nil {
		select {
		case <-t.ready:
		case <-t.ctx.Done():
		case <-ctx.Done():
		}
	}

	// A request that expired while waiting is refused even if the tenure is
	// ready by now: nothing may launch for a caller that has gone away.
	if t == nil || t.ctx.Err() != nil || !t.isReady() || ctx.Err() != nil {
		role, _ := s.instance.CurrentRole()
		s.writeNotActive(ctx, w, role)

		return ctx, nil, false
	}

	return pcsm.WithTenure(ctx, t.ctx), t.pipeline, true
}

// buildEnvelope assembles the response envelope from instance state and the
// live instance list. It returns nil unless more than one live instance is
// observed, so a single-instance deployment keeps responses byte-identical to
// the pre-HA API. Pessimistic by design: an instance-read error or a PCSM group
// momentarily observed as a single instance also omits the envelope, so clients
// must treat it as optional.
func (s *server) buildEnvelope(ctx context.Context) *ResponseEnvelope {
	instances, err := ha.Instances(ctx, s.targetCluster)
	if err != nil {
		log.New("http:envelope").Warn("list instances: " + err.Error())

		return nil
	}

	if len(instances) <= 1 {
		return nil
	}

	role, term := s.instance.CurrentRole()

	env := &ResponseEnvelope{
		Me:   meInfo{InstanceID: s.instance.InstanceID()},
		Role: role,
		Group: groupInfo{
			Name:      s.instance.Group(),
			Term:      term,
			Instances: make([]groupInstance, 0, len(instances)),
		},
	}

	for _, mem := range instances {
		env.Group.Instances = append(env.Group.Instances, groupInstance{
			InstanceID: mem.InstanceID,
			Host:       mem.Host,
			Port:       mem.Port,
			Role:       mem.Role,
		})
	}

	return env
}

// refusedNotActive answers 409 not_active when the pipeline refused a launch
// because the request's tenure had ended, and reports whether it did.
func (s *server) refusedNotActive(ctx context.Context, w http.ResponseWriter, err error) bool {
	if !errors.Is(err, pcsm.ErrNotActive) {
		return false
	}

	role, _ := s.instance.CurrentRole()
	s.writeNotActive(ctx, w, role)

	return true
}

func (s *server) writeNotActive(ctx context.Context, w http.ResponseWriter, role ha.Role) {
	env := s.buildEnvelope(ctx)

	msg := "This instance is " + string(role) + "."
	switch {
	case role == ha.RoleActive:
		msg += " Its ACTIVE tenure is not open for requests; retry."
	case activeInstanceAddr(env) != "":
		msg += " Active is running on " + activeInstanceAddr(env) + "."
	default:
		msg += " No active instance is currently known."
	}

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusConflict)

	err := json.NewEncoder(w).Encode(notActiveResponse{
		ResponseEnvelope: env,
		Ok:               false,
		Err:              "not_active",
		Message:          msg,
	})
	if err != nil {
		writeErrorStatus(w, http.StatusInternalServerError)
	}
}

// activeInstanceAddr returns the ACTIVE instance's "host:port", or "" when the
// envelope is nil or no ACTIVE is known.
func activeInstanceAddr(env *ResponseEnvelope) string {
	if env == nil {
		return ""
	}

	for _, mem := range env.Group.Instances {
		if mem.Role == ha.RoleActive {
			return fmt.Sprintf("%s:%d", mem.Host, mem.Port)
		}
	}

	return ""
}

// meInfo identifies the instance that produced a response.
type meInfo struct {
	InstanceID string `json:"instanceId"`
}

// groupInstance describes one live PCSM instance in the group.members response field.
type groupInstance struct {
	InstanceID string  `json:"instanceId"`
	Host       string  `json:"host,omitempty"`
	Port       int     `json:"port,omitempty"`
	Role       ha.Role `json:"role"`
}

// groupInfo is the responding instance's view of its PCSM group.
type groupInfo struct {
	Name      string          `json:"name,omitempty"`
	Term      ha.LeaseTerm    `json:"term"`
	Instances []groupInstance `json:"members"`
}

// ResponseEnvelope advertises the responding instance's identity and role,
// plus its view of the PCSM group.
//
// Embedded as a pointer so a single-instance deployment (nil envelope) omits
// the fields entirely. Must stay exported: encoding/json cannot decode into an
// embedded pointer to an unexported struct, which the CLI client relies on.
type ResponseEnvelope struct {
	Me    meInfo    `json:"me"`
	Role  ha.Role   `json:"role"`
	Group groupInfo `json:"group"`
}

// notActiveResponse is the HTTP 409 body for a request without a ready ACTIVE
// tenure. The optional envelope can identify the advertised ACTIVE instance.
type notActiveResponse struct {
	Ok      bool   `json:"ok"`
	Err     string `json:"error"`
	Message string `json:"message"`

	//nolint:embeddedstructfieldcheck // intentional: envelope must be last in JSON
	*ResponseEnvelope
}

// startRequest represents the request body for the /start endpoint.
type startRequest struct {
	// TargetWriteConcern sets this migration's data write concern; omitted means majority.
	TargetWriteConcern *string `json:"targetWriteConcern,omitempty"`

	// PauseOnInitialSync indicates whether to pause after the initial sync.
	PauseOnInitialSync bool `json:"pauseOnInitialSync,omitempty"`

	// IncludeNamespaces are the namespaces to include in the migration.
	IncludeNamespaces []string `json:"includeNamespaces,omitempty"`
	// ExcludeNamespaces are the namespaces to exclude from the migration.
	ExcludeNamespaces []string `json:"excludeNamespaces,omitempty"`
	// NSCollisionResolution is what the migration does on a namespace collision:
	// failDbs (also when omitted), failColls, dropDbs or dropColls.
	NSCollisionResolution string `json:"nsCollisionResolution,omitempty"`
	// NamespaceMapping maps a source database to the target database the migration
	// writes it into. Omitted or {} means no mapping; null is refused, and so
	// is a body that holds the field more than once.
	NamespaceMapping namespaceMapping `json:"namespaceMapping,omitempty"`

	// Clone tuning options (pointer types to distinguish "not set" from zero value)
	// CloneNumParallelCollections is the number of collections to clone in parallel.
	CloneNumParallelCollections *int `json:"cloneNumParallelCollections,omitempty"`
	// CloneNumReadWorkers is the number of read workers during clone.
	CloneNumReadWorkers *int `json:"cloneNumReadWorkers,omitempty"`
	// CloneNumInsertWorkers is the number of insert workers during clone.
	CloneNumInsertWorkers *int `json:"cloneNumInsertWorkers,omitempty"`
	// CloneSegmentSize is the segment size for clone operations (e.g., "100MB", "1GiB").
	CloneSegmentSize *string `json:"cloneSegmentSize,omitempty"`
	// CloneReadBatchSize is the read batch size during clone (e.g., "16MiB").
	CloneReadBatchSize *string `json:"cloneReadBatchSize,omitempty"`
	// CloneSkipPresplit indicates whether to skip target chunk pre-splitting.
	CloneSkipPresplit *bool `json:"cloneSkipPresplit,omitempty"`

	// ReplNumWorkers is the number of change replication workers.
	ReplNumWorkers *int `json:"replNumWorkers,omitempty"`
	// ReplChangeStreamBatchSize is the change stream batch size for change replication.
	ReplChangeStreamBatchSize *int `json:"replChangeStreamBatchSize,omitempty"`
	// ReplEventQueueSize is the event queue size between change stream reader and dispatcher.
	ReplEventQueueSize *int `json:"replEventQueueSize,omitempty"`
	// ReplWorkerQueueSize is the per-worker routed event queue size.
	ReplWorkerQueueSize *int `json:"replWorkerQueueSize,omitempty"`
	// ReplBulkOpsSize is the maximum number of operations per bulk write.
	ReplBulkOpsSize *int `json:"replBulkOpsSize,omitempty"`
	// ReplWorkerFlushInterval is the maximum interval between worker bulk write flushes (e.g., "1s", "500ms").
	ReplWorkerFlushInterval *string `json:"replWorkerFlushInterval,omitempty"`
	// ReplWorkerBulkQueueSize is the number of pending bulks per worker for async writes.
	ReplWorkerBulkQueueSize *int `json:"replWorkerBulkQueueSize,omitempty"`

	// UseCollectionBulkWrite indicates whether to use collection-level bulk write
	// instead of client bulk write.
	UseCollectionBulkWrite *bool `json:"useCollectionBulkWrite,omitempty"`
}

// setCloneTuning sets the clone options cfg holds a value for. skipPresplitSet
// sends the pre-split option even when it is false.
func (r *startRequest) setCloneTuning(cfg *config.CloneConfig, skipPresplitSet bool) error {
	r.CloneNumParallelCollections = nonZero(cfg.NumParallelCollections)
	r.CloneNumReadWorkers = nonZero(cfg.NumReadWorkers)
	r.CloneNumInsertWorkers = nonZero(cfg.NumInsertWorkers)

	if cfg.SegmentSize != "" {
		_, err := config.ParseAndValidateCloneSegmentSize(cfg.SegmentSize)
		if err != nil {
			return errors.Wrap(err, "invalid clone segment size")
		}
		r.CloneSegmentSize = &cfg.SegmentSize
	}

	if cfg.ReadBatchSize != "" {
		_, err := config.ParseAndValidateCloneReadBatchSize(cfg.ReadBatchSize)
		if err != nil {
			return errors.Wrap(err, "invalid clone read batch size")
		}
		r.CloneReadBatchSize = &cfg.ReadBatchSize
	}

	if skipPresplitSet || cfg.SkipPresplit {
		r.CloneSkipPresplit = &cfg.SkipPresplit
	}

	return nil
}

// setReplTuning sets the change replication options cfg holds a value for.
func (r *startRequest) setReplTuning(cfg *config.ReplConfig) {
	r.ReplNumWorkers = nonZero(cfg.NumWorkers)
	r.ReplChangeStreamBatchSize = nonZero(cfg.ChangeStreamBatchSize)
	r.ReplEventQueueSize = nonZero(cfg.EventQueueSize)
	r.ReplWorkerQueueSize = nonZero(cfg.WorkerQueueSize)
	r.ReplBulkOpsSize = nonZero(cfg.BulkOpsSize)
	r.ReplWorkerBulkQueueSize = nonZero(cfg.WorkerBulkQueueSize)

	if cfg.WorkerFlushInterval != 0 {
		r.ReplWorkerFlushInterval = new(cfg.WorkerFlushInterval.String())
	}
}

// namespaceMappingField is the key of [startRequest.NamespaceMapping].
const namespaceMappingField = "namespaceMapping"

// UnmarshalJSON decodes the /start body as the struct alone decodes, after
// refusing one that holds the namespace mapping more than once: the decoder
// keeps the last value of a repeated field, so the migration would start with
// whichever mapping came last, or with none. The field is repeated under
// every key the decoder reads into it: its own and any that differs from it
// by case alone ([strings.EqualFold]), such as "NamespaceMapping".
func (r *startRequest) UnmarshalJSON(data []byte) error {
	dec := json.NewDecoder(bytes.NewReader(data))

	tok, err := dec.Token()
	if err != nil {
		return errors.Wrap(err, "start request")
	}

	// A body that is not an object is left to the struct's decoding.
	isObject := tok == json.Delim('{')
	found := false

	for isObject && dec.More() {
		tok, err = dec.Token()
		if err != nil {
			return errors.Wrap(err, "start request")
		}

		key, _ := tok.(string) // An object key is always a string.

		var value json.RawMessage

		err = dec.Decode(&value)
		if err != nil {
			return errors.Wrap(err, "start request")
		}

		if !strings.EqualFold(key, namespaceMappingField) {
			continue
		}

		if found {
			return errors.Errorf("start request: field %q is repeated", namespaceMappingField)
		}

		found = true
	}

	// The fields without this method, so that decoding them does not call it
	// again.
	type startRequestFields startRequest

	//nolint:wrapcheck // The /start handler returns json's own reason in its 400 body.
	return json.Unmarshal(data, (*startRequestFields)(r))
}

// namespaceMapping is the namespaceMapping field of the /start body: source
// database to target database.
type namespaceMapping map[string]string

// UnmarshalJSON accepts only an object whose every value is a string. A null,
// a value of another type, or an entry whose value is null or not a string is
// an error: decoding those into a plain map would drop the mapping the caller
// supplied and start a migration without it. A name the decoder cannot represent is
// an error too: it reads bytes that are not UTF-8 and an escape of a
// surrogate without its pair as U+FFFD, which names another database. A
// U+FFFD the caller wrote is kept. A repeated source keeps its last target.
// An empty object decodes to nil, the same as an absent field.
func (m *namespaceMapping) UnmarshalJSON(data []byte) error {
	if !utf8.Valid(data) || hasUnpairedSurrogate(data) {
		return errors.New("namespaceMapping: a name is not valid Unicode")
	}

	dec := json.NewDecoder(bytes.NewReader(data))

	tok, err := dec.Token()
	if err != nil {
		return errors.Wrap(err, "namespaceMapping")
	}

	if tok != json.Delim('{') {
		return errors.New("namespaceMapping: not an object")
	}

	var mapping namespaceMapping

	for dec.More() {
		tok, err = dec.Token()
		if err != nil {
			return errors.Wrap(err, "namespaceMapping")
		}

		src, _ := tok.(string) // An object key is always a string.

		tok, err = dec.Token()
		if err != nil {
			return errors.Wrap(err, "namespaceMapping")
		}

		dst, ok := tok.(string)
		if !ok {
			return errors.Errorf("namespaceMapping: entry %q is not a string", src)
		}

		if mapping == nil {
			mapping = make(namespaceMapping)
		}

		mapping[src] = dst
	}

	*m = mapping

	return nil
}

// hasUnpairedSurrogate reports whether a string of the JSON value data holds
// the \u escape of a UTF-16 surrogate that is not followed by the escape of
// the other half of its pair. data is valid JSON, where a backslash occurs
// only inside a string.
func hasUnpairedSurrogate(data []byte) bool {
	for i := 0; i < len(data); i++ {
		if data[i] != '\\' {
			continue
		}

		unit, ok := escapedUTF16(data[i:])
		if !ok {
			i++ // Another escape: its second byte starts none.

			continue
		}

		i += 5

		if !utf16.IsSurrogate(unit) {
			continue
		}

		low, ok := escapedUTF16(data[i+1:])
		if !ok || utf16.DecodeRune(unit, low) == unicode.ReplacementChar {
			return true
		}

		i += 6
	}

	return false
}

// escapedUTF16 returns the UTF-16 code unit of the \uXXXX escape that data
// begins with.
func escapedUTF16(data []byte) (rune, bool) {
	if len(data) < 6 || data[0] != '\\' || data[1] != 'u' {
		return 0, false
	}

	unit, err := strconv.ParseUint(string(data[2:6]), 16, 16)

	return rune(unit), err == nil
}

// clientResponse is implemented by all API response types to allow
// doClientRequest to extract errors uniformly.
type clientResponse interface {
	IsOk() bool
	GetError() string
}

// startResponse represents the response body for the /start endpoint.
type startResponse struct {
	// Ok indicates if the operation was successful.
	Ok bool `json:"ok"`
	// Err is the error message if the operation failed.
	Err string `json:"error,omitempty"`

	//nolint:embeddedstructfieldcheck // intentional: envelope must be last in JSON
	*ResponseEnvelope
}

func (r startResponse) IsOk() bool       { return r.Ok }
func (r startResponse) GetError() string { return r.Err }

// finalizeResponse represents the response body for the /finalize endpoint.
type finalizeResponse struct {
	// Ok indicates if the operation was successful.
	Ok bool `json:"ok"`
	// Err is the error message if the operation failed.
	Err string `json:"error,omitempty"`

	//nolint:embeddedstructfieldcheck // intentional: envelope must be last in JSON
	*ResponseEnvelope
}

func (r finalizeResponse) IsOk() bool       { return r.Ok }
func (r finalizeResponse) GetError() string { return r.Err }

// statusResponse represents the response body for the /status endpoint.
type statusResponse struct {
	// PauseOnInitialSync indicates whether an automatic pause on initial sync
	// is still pending.
	PauseOnInitialSync bool `json:"pauseOnInitialSync,omitempty"`
	// NSCollisionResolution is the migration's namespace collision resolution.
	NSCollisionResolution catalog.CollisionResolution `json:"nsCollisionResolution,omitempty"`
	// NamespaceMapping is the migration's namespace mapping, source database to
	// target database. Omitted when the migration has none.
	NamespaceMapping map[string]string `json:"namespaceMapping,omitempty"`

	// Ok indicates if the operation was successful.
	Ok bool `json:"ok"`
	// Err is the error message if the operation failed.
	Err string `json:"error,omitempty"`

	// State is the current state of the migration.
	State pcsm.State `json:"state"`
	// Info provides additional information about the current state.
	Info string `json:"info,omitempty"`

	// LagTimeSeconds is the current migration lag in logical seconds.
	LagTimeSeconds int64 `json:"lagTimeSeconds"`
	// EventsRead is the number of events read from the source. Not counting tick events.
	EventsRead int64 `json:"eventsRead"`
	// EventsApplied is the number of events applied.
	EventsApplied int64 `json:"eventsApplied"`
	// LastReplicatedTime is the last replicated time; a highwatermark token
	// can advance it beyond the inclusive resume point.
	LastReplicatedTime *lastReplicatedTime `json:"lastReplicatedOpTime,omitempty"`

	// InitialSync contains the initial sync status details.
	InitialSync *statusInitialSyncResponse `json:"initialSync,omitempty"`

	// Finalization contains the finalize stage status details.
	Finalization *statusFinalizationResponse `json:"finalization,omitempty"`

	//nolint:embeddedstructfieldcheck // intentional: envelope must be last in JSON
	*ResponseEnvelope
}

func (r statusResponse) IsOk() bool       { return r.Ok }
func (r statusResponse) GetError() string { return r.Err }

type lastReplicatedTime struct {
	TS      string `json:"ts"`
	ISODate string `json:"isoDate"`
}

// statusInitialSyncResponse represents the initial sync status in the /status response.
type statusInitialSyncResponse struct {
	// LagTimeSeconds is the migration lag in logical seconds until the initial sync completed.
	LagTimeSeconds int64 `json:"lagTimeSeconds,omitempty"`

	// EstimatedCloneSizeBytes is the estimated total size of the clone in bytes.
	EstimatedCloneSizeBytes uint64 `json:"estimatedCloneSizeBytes,omitempty"`
	// ClonedSizeBytes is the size of the data that has been cloned.
	ClonedSizeBytes uint64 `json:"clonedSizeBytes"`

	// Completed indicates if the initial sync is completed.
	Completed bool `json:"completed"`
	// CloneCompleted indicates if the cloning process is completed.
	CloneCompleted bool `json:"cloneCompleted"`
}

// statusFinalizationResponse represents the finalize-stage status in the /status response.
type statusFinalizationResponse struct {
	// Completed indicates whether the finalize stage has finished successfully.
	Completed bool `json:"completed"`
	// StartedAt is when the finalize stage was triggered. Omitted when the
	// finalization status was restored from a recovered checkpoint, since
	// the trigger timestamp is not persisted.
	StartedAt *time.Time `json:"startedAt,omitempty"`
	// CompletedAt is when the finalize stage finished. Omitted while in progress.
	CompletedAt *time.Time `json:"completedAt,omitempty"`

	// UnsuccessfulIndexes lists indexes that did not complete cleanly during
	// the migration and were not recovered during finalize. Empty until the
	// finalize stage completes.
	UnsuccessfulIndexes []unsuccessfulIndexResponse `json:"unsuccessfulIndexes,omitempty"`
}

// unsuccessfulIndexResponse describes a single index that did not finalize cleanly.
type unsuccessfulIndexResponse struct {
	// Namespace is the database and collection (db.coll) of the index on the source.
	Namespace string `json:"namespace"`
	// TargetNamespace is the namespace of the index on the target. Omitted
	// when the target database has the source database's name.
	TargetNamespace string `json:"targetNamespace,omitempty"`
	// IndexName is the name of the index.
	IndexName string `json:"indexName"`
	// Type categorizes why the index is unsuccessful: "failed", "incomplete", or "inconsistent".
	Type string `json:"type"`
	// Keys is the index key spec, encoded as a JSON object preserving field order.
	Keys json.RawMessage `json:"keys,omitempty"`
	// Reason is a human-readable explanation of why the index is unsuccessful.
	Reason string `json:"reason"`
}

// pauseResponse represents the response body for the /pause endpoint.
type pauseResponse struct {
	// Ok indicates if the operation was successful.
	Ok bool `json:"ok"`
	// Err is the error message if the operation failed.
	Err string `json:"error,omitempty"`

	//nolint:embeddedstructfieldcheck // intentional: envelope must be last in JSON
	*ResponseEnvelope
}

func (r pauseResponse) IsOk() bool       { return r.Ok }
func (r pauseResponse) GetError() string { return r.Err }

// resumeRequest represents the request body for the /resume endpoint.
type resumeRequest struct {
	// FromFailure indicates whether to resume from a failed state.
	FromFailure bool `json:"fromFailure,omitempty"`
}

// resumeResponse represents the response body for the /resume
// endpoint.
type resumeResponse struct {
	// Ok indicates if the operation was successful.
	Ok bool `json:"ok"`
	// Err is the error message if the operation failed.
	Err string `json:"error,omitempty"`

	//nolint:embeddedstructfieldcheck // intentional: envelope must be last in JSON
	*ResponseEnvelope
}

func (r resumeResponse) IsOk() bool       { return r.Ok }
func (r resumeResponse) GetError() string { return r.Err }

type PCSMClient struct {
	port int
}

func NewClient(port int) PCSMClient {
	return PCSMClient{port: port}
}

// Status sends a request to get the status of the migration.
// It always prints the full JSON response.
func (c PCSMClient) Status(ctx context.Context) error {
	return doStatusRequest(ctx, c.port)
}

func doStatusRequest(ctx context.Context, port int) error {
	url := fmt.Sprintf("http://localhost:%d/status", port)

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
	if err != nil {
		return errors.Wrap(err, "build request")
	}

	log.Ctx(ctx).Debugf("GET /status")

	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return errors.Wrap(err, "request")
	}
	defer res.Body.Close()

	data, err := io.ReadAll(res.Body)
	if err != nil {
		return errors.Wrap(err, "read response")
	}

	// A STANDBY rejects /status with 409 and a not_active envelope. Print it,
	// then return the message as the error.
	if res.StatusCode == http.StatusConflict {
		var na notActiveResponse
		if json.Unmarshal(data, &na) == nil && na.Message != "" {
			_ = printJSON(na) // best-effort; the message error below is authoritative

			return errors.New(na.Message)
		}
	}

	var resp statusResponse

	err = json.Unmarshal(data, &resp)
	if err != nil {
		return errors.Wrap(err, "decode response")
	}

	err = printJSON(resp)
	if err != nil {
		return errors.Wrap(err, "print response")
	}

	if !resp.IsOk() {
		return errors.New(resp.GetError())
	}

	return nil
}

// Start sends a request to start a migration.
func (c PCSMClient) Start(ctx context.Context, req startRequest) error {
	return doClientRequest[startResponse](ctx, c.port, http.MethodPost, "start", req)
}

// Finalize sends a request to finalize the migration.
func (c PCSMClient) Finalize(ctx context.Context) error {
	return doClientRequest[finalizeResponse](ctx, c.port, http.MethodPost, "finalize", nil)
}

// Pause sends a request to pause change replication.
func (c PCSMClient) Pause(ctx context.Context) error {
	return doClientRequest[pauseResponse](ctx, c.port, http.MethodPost, "pause", nil)
}

// Resume sends a request to resume change replication.
func (c PCSMClient) Resume(ctx context.Context, req resumeRequest) error {
	return doClientRequest[resumeResponse](ctx, c.port, http.MethodPost, "resume", req)
}

func resetState(ctx context.Context, cfg *config.Config) error {
	target, err := mdb.Connect(ctx, cfg.Target, cfg)
	if err != nil {
		return errors.Wrap(err, "connect")
	}

	defer disconnectTarget(ctx, target)

	// Liveness and legacy cleanup run before the lease goes: a failure between
	// deleting the lease and deleting the checkpoint would restart lease terms
	// below the surviving checkpoint's.
	err = ha.DeleteInstances(ctx, target)
	if err != nil {
		return errors.Wrap(err, "delete instances")
	}

	// Part of the 0.9.0 -> 0.10.0 version change; startup separately refuses to run
	// against a live 0.9 instance via checkNoLegacyInstance.
	err = dropLegacyHeartbeat(ctx, target)
	if err != nil {
		return errors.Wrap(err, "drop legacy heartbeat")
	}

	err = ha.DeleteLease(ctx, target)
	if err != nil {
		return errors.Wrap(err, "delete lease")
	}

	err = DeleteCheckpoint(ctx, target)
	if err != nil {
		return errors.Wrap(err, "delete checkpoint")
	}

	return nil
}

// dropLegacyHeartbeat removes the pre-0.10.0 heartbeat collection.
func dropLegacyHeartbeat(ctx context.Context, target *mongo.Client) error {
	err := target.Database(config.PCSMDatabase).
		Collection(config.LegacyHeartbeatCollection).
		Drop(ctx)

	return errors.Wrap(err, "drop legacy heartbeat collection")
}

func buildVersion() string {
	return Version + " " + GitCommit + " " + BuildTime
}

// nonZero returns a pointer to v, or nil when v is its zero value: the request
// omits what the user left unset.
func nonZero[T comparable](v T) *T {
	var zero T
	if v == zero {
		return nil
	}

	return &v
}

// disconnectTarget closes the target connection of a reset. The reset already
// has its result, so a failed disconnect is only logged.
func disconnectTarget(ctx context.Context, target *mongo.Client) {
	err := util.CtxWithTimeout(ctx, config.DisconnectTimeout, target.Disconnect)
	if err != nil {
		log.Ctx(ctx).Warn("Disconnect: " + err.Error())
	}
}

// writeErrorStatus replies with an HTTP error whose body is the text of its status code.
func writeErrorStatus(w http.ResponseWriter, code int) {
	http.Error(w, http.StatusText(code), code)
}

// writeResponse writes the response as JSON to the ResponseWriter.
func writeResponse[T any](w http.ResponseWriter, resp T) {
	err := json.NewEncoder(w).Encode(resp)
	if err != nil {
		writeErrorStatus(w, http.StatusInternalServerError)
	}
}

// override sets *option to the value of the request, if the request holds one.
func override[T any](option, value *T) {
	if value != nil {
		*option = *value
	}
}

// printJSON writes v to stdout as indented JSON.
func printJSON(v any) error {
	enc := json.NewEncoder(os.Stdout)
	enc.SetIndent("", "  ")

	return enc.Encode(v) //nolint:wrapcheck // The callers wrap it as a print error or ignore it.
}

func doClientRequest[T clientResponse](ctx context.Context, port int, method, path string, body any) error {
	url := fmt.Sprintf("http://localhost:%d/%s", port, path)

	bodyData := []byte("")
	if body != nil {
		var err error
		bodyData, err = json.Marshal(body)
		if err != nil {
			return errors.Wrap(err, "encode request")
		}
	}

	req, err := http.NewRequestWithContext(ctx, method, url, bytes.NewReader(bodyData))
	if err != nil {
		return errors.Wrap(err, "build request")
	}

	log.Ctx(ctx).Debugf("POST /%s %s", path, string(bodyData))

	res, err := http.DefaultClient.Do(req)
	if err != nil {
		return errors.Wrap(err, "request")
	}
	defer res.Body.Close()

	data, err := io.ReadAll(res.Body)
	if err != nil {
		return errors.Wrap(err, "read response")
	}

	if res.StatusCode == http.StatusConflict {
		message, ok := printNotActive(data)
		if ok {
			return errors.New(message)
		}
	}

	var resp T

	err = json.Unmarshal(data, &resp)
	if err != nil {
		return errors.Wrap(err, "decode response")
	}

	if !resp.IsOk() {
		return errors.New(resp.GetError())
	}

	err = printJSON(resp)

	return errors.Wrap(err, "print response")
}

// printNotActive prints a not_active envelope and returns its message, or false
// when data is not one. A STANDBY rejects commands with 409 and the envelope,
// which lets the operator locate the ACTIVE.
func printNotActive(data []byte) (string, bool) {
	var na notActiveResponse
	if json.Unmarshal(data, &na) != nil || na.Message == "" {
		return "", false
	}

	_ = printJSON(na) // best-effort; the message is authoritative

	return na.Message, true
}
