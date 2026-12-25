package mdb

import (
	"context"
	"net"
	"net/url"
	"slices"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/mongo/options"
	"go.mongodb.org/mongo-driver/v2/mongo/readconcern"
	"go.mongodb.org/mongo-driver/v2/mongo/readpref"
	"go.mongodb.org/mongo-driver/v2/mongo/writeconcern"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/connstring"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// DriverDefaultMaxPoolSize mirrors the MongoDB Go driver's default maxPoolSize,
// applied to a client when the connection string omits the option.
const DriverDefaultMaxPoolSize uint64 = 100

// abortOnCloseDialer dials like net.Dialer and sets SO_LINGER to zero on
// every TCP connection, so Close sends RST and discards unsent data instead of
// queuing a FIN behind it. Closing a target connection must discard unsent
// data: otherwise a write buffered during a partition can be retransmitted
// after the instance loses its lease. This is connection containment, not
// server-side fencing of target data writes.
type abortOnCloseDialer struct {
	net.Dialer
}

func (d *abortOnCloseDialer) DialContext(ctx context.Context, network, address string) (net.Conn, error) {
	conn, err := d.Dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, err //nolint:wrapcheck // the driver classifies dial errors itself
	}

	tcp, ok := conn.(*net.TCPConn)
	if !ok {
		return conn, nil
	}

	err = tcp.SetLinger(0)
	if err != nil {
		_ = conn.Close()

		return nil, errors.Wrap(err, "set SO_LINGER")
	}

	return conn, nil
}

// Connect establishes a client connection to a MongoDB deployment using the provided URI.
func Connect(ctx context.Context, uri string, cfg *config.Config) (*mongo.Client, error) {
	opts, err := clientOptions(ctx, uri, cfg)
	if err != nil {
		return nil, err
	}

	conn, err := mongo.Connect(opts)
	if err != nil {
		return nil, err //nolint:wrapcheck // The callers wrap it as a connect error.
	}

	err = util.CtxWithTimeout(ctx, config.PingTimeout, func(ctx context.Context) error {
		return conn.Ping(ctx, nil)
	})
	if err != nil {
		err1 := util.CtxWithTimeout(ctx, config.DisconnectTimeout, conn.Disconnect)
		if err1 != nil {
			log.Ctx(ctx).Warn("Disconnect: " + err1.Error())
		}

		return nil, errors.Wrap(err, "ping")
	}

	return conn, nil
}

// clientOptions returns the options of the client for uri, which is the source
// or the target of cfg.
func clientOptions(ctx context.Context, uri string, cfg *config.Config) (*options.ClientOptions, error) {
	if uri == "" {
		return nil, errors.New("invalid MongoDB URI")
	}

	_, err := connstring.ParseAndValidate(uri)
	if err != nil {
		return nil, errors.Wrap(err, "parse and validate MongoDB URI")
	}

	sanitizedURI, err := sanitizeMongoURI(uri)
	if err != nil {
		return nil, errors.Wrap(err, "sanitize MongoDB URI")
	}

	opts := options.Client().ApplyURI(sanitizedURI).
		SetServerAPIOptions(
			options.ServerAPI(options.ServerAPIVersion1).
				SetStrict(false).
				SetDeprecationErrors(true),
		).
		SetReadPreference(readpref.Primary()).
		SetReadConcern(readconcern.Majority()).
		SetWriteConcern(writeconcern.Majority()).
		SetTimeout(cfg.MongoDB.OperationTimeout)

	role := "source"
	if uri == cfg.Target {
		role = "target"

		opts.SetDialer(&abortOnCloseDialer{})
	}

	compressors := clientCompressors(uri, cfg)
	log.New("connect").Infof("Config: %s client compressors: %v", role, compressors)
	opts.SetCompressors(compressors)

	logMaxPoolSize(role, opts.MaxPoolSize)

	if config.MongoLogEnabled {
		opts = opts.SetLoggerOptions(options.Logger().
			SetSink(log.MongoLogger(ctx)).
			SetComponentLevel(config.MongoLogComponent, config.MongoLogLevel))
	}

	return opts, nil
}

func sanitizeMongoURI(uri string) (string, error) {
	idx := strings.IndexRune(uri, '?')
	if idx == -1 {
		return uri, nil
	}

	pairs := strings.FieldsFunc(uri[idx+1:], func(r rune) bool { return r == '&' || r == ';' })
	allowed := make([]string, 0, len(pairs))
	for _, p := range pairs {
		key, _, _ := strings.Cut(p, "=")

		k, err := url.QueryUnescape(key)
		if err != nil {
			return "", errors.Wrapf(err, "invalid option key %q", key)
		}

		if !slices.Contains(allowedConnStringOptions, strings.ToLower(k)) {
			log.New("connect").Warnf("Connection string option %q is not allowed", key)

			continue
		}

		allowed = append(allowed, p)
	}

	ret := uri[:idx] + "?" + strings.Join(allowed, "&")

	return ret, nil
}

func clientCompressors(uri string, cfg *config.Config) []string {
	if uri == cfg.Target && len(cfg.MongoDB.TargetCompressors) > 0 {
		return cfg.MongoDB.TargetCompressors
	}

	if uri == cfg.Source && len(cfg.MongoDB.SourceCompressors) > 0 {
		return cfg.MongoDB.SourceCompressors
	}

	return config.DefaultClientCompressors()
}

func logMaxPoolSize(role string, size *uint64) {
	switch {
	case size == nil:
		log.New("connect").Infof("Config: %s client maxPoolSize: %d (driver default)", role, DriverDefaultMaxPoolSize)
	case *size == 0:
		log.New("connect").Infof("Config: %s client maxPoolSize: 0 (unlimited)", role)
	default:
		log.New("connect").Infof("Config: %s client maxPoolSize: %d", role, *size)
	}
}

//nolint:gochecknoglobals // Read-only; a slice can't be a constant.
var allowedConnStringOptions = []string{
	"appname",
	"replicaset",

	"maxpoolsize",

	"authsource",
	"authmechanism",
	"authmechanismproperties",
	"gssapiservicename",

	"tls",
	"ssl",
	"tlscertificatekeyfile",
	"tlscertificatekeyfilepassword",
	"tlscafile",
	"tlsallowinvalidcertificates",
	"tlsallowinvalidhostnames",
	"tlsinsecure",
}
