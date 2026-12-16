package main //nolint:testpackage // Exercise the start command, the /start handler and its tenure together.

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/event"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/ha"
	"github.com/percona/percona-clustersync-mongodb/pcsm"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/util"
)

// runStartCommand executes the start command against a recording HTTP server
// and returns the body of every request the server received.
func runStartCommand(t *testing.T, args ...string) ([][]byte, error) {
	t.Helper()

	var (
		mu     sync.Mutex
		bodies [][]byte
	)

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		assert.NoError(t, err, "read start request")

		mu.Lock()
		bodies = append(bodies, body)
		mu.Unlock()

		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(startResponse{Ok: true}), "encode start response")
	}))
	defer srv.Close()

	addr, ok := srv.Listener.Addr().(*net.TCPAddr)
	require.True(t, ok)

	// The loaded default write concern, so the body holds only what the flags set.
	cmd := newStartCmd(&config.Config{Port: addr.Port, TargetWriteConcern: "majority"})
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs(args)
	err := util.CtxWithTimeout(t.Context(), 5*time.Second, cmd.ExecuteContext)

	mu.Lock()
	defer mu.Unlock()

	return bodies, err //nolint:wrapcheck // Tests assert the command's own error text.
}

func TestStartCommandSendsNamespaceMapping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		args []string
		want string
	}{
		{
			name: "comma-separated and repeated occurrences",
			args: []string{"--namespace-mapping", "a=x,b=y", "--namespace-mapping", "c=z"},
			want: `{"namespaceMapping":{"a":"x","b":"y","c":"z"}}`,
		},
		{
			name: "repeated source keeps the last target",
			args: []string{"--namespace-mapping", "a=x", "--namespace-mapping", "a=y"},
			want: `{"namespaceMapping":{"a":"y"}}`,
		},
		{
			name: "repeated source inside one occurrence keeps the last target",
			args: []string{"--namespace-mapping=a=x,a=y"},
			want: `{"namespaceMapping":{"a":"y"}}`,
		},
		{
			name: "with a namespace filter",
			args: []string{"--include-namespaces=a.*", "--namespace-mapping=a=x"},
			want: `{"includeNamespaces":["a.*"],"namespaceMapping":{"a":"x"}}`,
		},
		{
			name: "no flag sends no field",
			args: []string{},
			want: `{}`,
		},
		{
			name: "replacement character the caller wrote",
			args: []string{"--namespace-mapping", "a\uFFFD=x\uFFFD"},
			want: `{"namespaceMapping":{"a\ufffd":"x\ufffd"}}`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bodies, err := runStartCommand(t, tt.args...)

			require.NoError(t, err)
			require.Len(t, bodies, 1)
			assert.JSONEq(t, tt.want, string(bodies[0]))
		})
	}
}

// An entry that is not valid UTF-8 cannot be sent as it was given: the body
// would carry U+FFFD in place of its bytes, and the server would map another
// database. The command refuses it before any HTTP request.
func TestStartCommandRejectsNamespaceMappingThatIsNotUTF8BeforeHTTP(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		args  []string
		entry string
	}{
		{name: "source", args: []string{"--namespace-mapping", "a\xff=x"}, entry: "a\xff=x"},
		{name: "target", args: []string{"--namespace-mapping", "a=x\xff"}, entry: "a=x\xff"},
		{name: "equals form", args: []string{"--namespace-mapping=a=\xff"}, entry: "a=\xff"},
		{name: "truncated sequence", args: []string{"--namespace-mapping", "a=x\xe2\x82"}, entry: "a=x\xe2\x82"},
		{name: "encoded surrogate", args: []string{"--namespace-mapping", "a\xed\xa0\x80=x"}, entry: "a\xed\xa0\x80=x"},
		{name: "after a valid entry", args: []string{"--namespace-mapping", "a=x,b\xff=y"}, entry: "b\xff=y"},
		{name: "before a valid entry", args: []string{"--namespace-mapping", "b=y\xff,a=x"}, entry: "b=y\xff"},
		{
			name: "occurrence after a valid one",
			args: []string{"--namespace-mapping", "a=x", "--namespace-mapping", "\xffb=y"}, entry: "\xffb=y",
		},
		{
			name: "beside the replacement character",
			args: []string{"--namespace-mapping", "a\uFFFD=x\xff"}, entry: "a\uFFFD=x\xff",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			require.False(t, utf8.ValidString(tt.entry))

			bodies, err := runStartCommand(t, tt.args...)

			require.EqualError(t, err, fmt.Sprintf("invalid --namespace-mapping entry %q: expected src=dst", tt.entry))
			require.Empty(t, bodies, "the command must fail before any HTTP request")
		})
	}
}

func TestStartCommandRejectsNamespaceMappingBeforeHTTP(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		args  []string
		entry string
	}{
		{name: "sole empty occurrence", args: []string{"--namespace-mapping", ""}, entry: ""},
		{name: "sole empty occurrence, equals form", args: []string{"--namespace-mapping="}, entry: ""},
		{
			name: "empty occurrence after a valid one",
			args: []string{"--namespace-mapping", "a=x", "--namespace-mapping", ""}, entry: "",
		},
		{
			name: "empty occurrence before a valid one",
			args: []string{"--namespace-mapping", "", "--namespace-mapping", "a=x"}, entry: "",
		},
		{name: "trailing comma", args: []string{"--namespace-mapping", "a=x,"}, entry: ""},
		{name: "leading comma", args: []string{"--namespace-mapping", ",a=x"}, entry: ""},
		{name: "two separators", args: []string{"--namespace-mapping", "a=b=c"}, entry: "a=b=c"},
		{name: "empty target", args: []string{"--namespace-mapping", "a="}, entry: "a="},
		{name: "empty source", args: []string{"--namespace-mapping", "=b"}, entry: "=b"},
		{name: "no separator", args: []string{"--namespace-mapping", "a"}, entry: "a"},
		{name: "bad entry after a valid one", args: []string{"--namespace-mapping", "a=x,b"}, entry: "b"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bodies, err := runStartCommand(t, tt.args...)

			require.EqualError(t, err, `invalid --namespace-mapping entry "`+tt.entry+`": expected src=dst`)
			require.Empty(t, bodies, "the command must fail before any HTTP request")
		})
	}
}

func TestStartRequestDecodesNamespaceMapping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		body    string
		want    map[string]string
		wantErr bool
	}{
		{name: "absent", body: `{}`},
		{name: "empty object", body: `{"namespaceMapping":{}}`},
		{name: "object", body: `{"namespaceMapping":{"a":"x","b":"y"}}`, want: map[string]string{"a": "x", "b": "y"}},
		{
			name: "repeated source keeps the last target",
			body: `{"namespaceMapping":{"a":"x","a":"y"}}`, want: map[string]string{"a": "y"},
		},
		{name: "null", body: `{"namespaceMapping":null}`, wantErr: true},
		{name: "string", body: `{"namespaceMapping":"a=b"}`, wantErr: true},
		{name: "array", body: `{"namespaceMapping":["a=b"]}`, wantErr: true},
		{name: "number", body: `{"namespaceMapping":1}`, wantErr: true},
		{name: "false", body: `{"namespaceMapping":false}`, wantErr: true},
		{name: "null entry", body: `{"namespaceMapping":{"a":null}}`, wantErr: true},
		{name: "number entry", body: `{"namespaceMapping":{"a":1}}`, wantErr: true},
		{name: "boolean entry", body: `{"namespaceMapping":{"a":true}}`, wantErr: true},
		{name: "object entry", body: `{"namespaceMapping":{"a":{"b":"c"}}}`, wantErr: true},
		{name: "array entry", body: `{"namespaceMapping":{"a":["b"]}}`, wantErr: true},
		{name: "null entry after a string", body: `{"namespaceMapping":{"a":"x","a":null}}`, wantErr: true},
		{name: "null entry before a string", body: `{"namespaceMapping":{"a":null,"a":"x"}}`, wantErr: true},
		{name: "null entry beside a string", body: `{"namespaceMapping":{"a":"x","b":null}}`, wantErr: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var req startRequest
			err := json.Unmarshal([]byte(tt.body), &req)
			if tt.wantErr {
				require.Error(t, err)

				return
			}
			require.NoError(t, err)

			opts, err := resolveStartOptions(&config.Config{}, req)
			require.NoError(t, err)
			if tt.want == nil {
				assert.Empty(t, opts.NamespaceMapping)

				return
			}
			assert.Equal(t, tt.want, opts.NamespaceMapping)
		})
	}
}

// TestStartRequestDecodesOtherFieldsBesideNamespaceMapping pins that the
// mapping's own decoding leaves the fields around it as they were.
func TestStartRequestDecodesOtherFieldsBesideNamespaceMapping(t *testing.T) {
	t.Parallel()

	var req startRequest
	require.NoError(t, json.Unmarshal([]byte(`{
		"includeNamespaces": ["a.*"],
		"namespaceMapping": {"a": "x"},
		"nsCollisionResolution": "dropColls",
		"excludeNamespaces": null,
		"cloneNumReadWorkers": 3
	}`), &req))

	opts, err := resolveStartOptions(&config.Config{}, req)

	require.NoError(t, err)
	assert.Equal(t, []string{"a.*"}, opts.IncludeNamespaces)
	assert.Nil(t, opts.ExcludeNamespaces)
	assert.Equal(t, map[string]string{"a": "x"}, opts.NamespaceMapping)
	assert.Equal(t, catalog.CollisionDropCollections, opts.NSCollisionResolution)
	assert.Equal(t, 3, opts.Clone.ReadWorkers)
}

// The decoder reads the mapping from its own key and from every key that
// differs from it by case alone. Each spelling is decoded on its own, which
// shows whether the decoder reads it, and beside the field's own key, where
// one the decoder reads is the mapping stored twice.
func TestStartRequestNamespaceMappingSpellings(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		// spelling is a key as the body holds it, escapes included.
		spelling string
		// read reports whether the decoder reads the mapping from it.
		read bool
	}{
		{"namespaceMapping", true},
		{"NamespaceMapping", true},
		{"NAMESPACEMAPPING", true},
		{"namespacemapping", true},
		{`\u006eamespaceMapping`, true},
		{`namespace\u004dapping`, true},
		{"name\u017fpaceMapping", true}, // U+017F folds to s.
		{"namespace_mapping", false},
		{"namespace-mapping", false},
		{"namespaceMappings", false},
		{"namespaceMapping ", false},
		{"nsMapping", false},
	} {
		t.Run(tt.spelling, func(t *testing.T) {
			t.Parallel()

			var alone startRequest
			require.NoError(t, json.Unmarshal([]byte(`{"`+tt.spelling+`":{"a":"x"}}`), &alone))
			if tt.read {
				require.Equal(t, namespaceMapping{"a": "x"}, alone.NamespaceMapping, "the decoder's reading")
			} else {
				require.Nil(t, alone.NamespaceMapping, "the decoder's reading")
			}

			for _, body := range []string{
				`{"namespaceMapping":{"a":"x"},"` + tt.spelling + `":{}}`,
				`{"` + tt.spelling + `":{},"includeNamespaces":["a.*"],"namespaceMapping":{"a":"x"}}`,
			} {
				var beside startRequest
				err := json.Unmarshal([]byte(body), &beside)
				if tt.read {
					require.EqualError(t, err, `start request: field "namespaceMapping" is repeated`, body)

					continue
				}

				require.NoError(t, err, body)
				assert.Equal(t, namespaceMapping{"a": "x"}, beside.NamespaceMapping, body)
			}
		})
	}
}

// The repeated-mapping check leaves every other body as the struct alone
// decodes it: the same fields, and an error for the same bodies. A repeated
// field other than the mapping still keeps its last value.
func TestStartRequestDecodesAsItsFields(t *testing.T) {
	t.Parallel()

	type fields startRequest

	for _, body := range []string{
		`{}`,
		` { } `,
		`null`,
		`[]`,
		`"x"`,
		`1`,
		`true`,
		`{"unknown":1}`,
		`{"namespaceMapping":{"a":"x"}}`,
		`{"NamespaceMapping":{"a":"x"},"pauseOnInitialSync":true}`,
		`{"namespaceMapping":{"a":"x","a":"y"}}`,
		`{"namespaceMapping":null}`,
		`{"includeNamespaces":["a.*"],"includeNamespaces":["b.*"]}`,
		`{"includeNamespaces":["a.*"],"IncludeNamespaces":null}`,
		`{"cloneNumReadWorkers":3,"cloneNumReadWorkers":4,"CLONENUMREADWORKERS":5}`,
		`{"cloneNumReadWorkers":"x"}`,
		`{"cloneNumReadWorkers":"x","namespaceMapping":{"a":"x"}}`,
		`{"targetWriteConcern":"1","nsCollisionResolution":"dropDbs","nsCollisionResolution":"failDbs"}`,
		`{"nested":{"namespaceMapping":{},"namespaceMapping":{}},"namespaceMapping":{"a":"x"}}`,
		`{"includeNamespaces":[{"namespaceMapping":1,"namespaceMapping":2}]}`,
	} {
		var want fields
		wantErr := json.Unmarshal([]byte(body), &want)

		var got startRequest
		err := json.Unmarshal([]byte(body), &got)

		if wantErr != nil {
			require.Error(t, err, body)
		} else {
			require.NoError(t, err, body)
		}
		assert.Equal(t, startRequest(want), got, body)
	}
}

// The decoder reads bytes that are not UTF-8 and the escape of a surrogate
// without its pair as U+FFFD. A mapping with such a name is refused: it
// would map another database. A U+FFFD the caller wrote, as the character or
// as its escape, is a name like any other.
func TestStartRequestRefusesNamespaceMappingNameItCannotRepresent(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		// mapping is the namespaceMapping value of the body.
		mapping string
		// want is the decoded mapping, nil when the body is refused.
		want map[string]string
	}{
		{name: "invalid byte in a source", mapping: "{\"a\xff\":\"x\"}"},
		{name: "invalid byte in a target", mapping: "{\"a\":\"x\xff\"}"},
		{name: "truncated sequence", mapping: "{\"a\":\"x\xe2\x82\"}"},
		{name: "encoded surrogate", mapping: "{\"a\xed\xa0\x80\":\"x\"}"},
		{name: "invalid byte after a sound entry", mapping: "{\"a\":\"x\",\"b\":\"y\xff\"}"},
		{name: "invalid byte in a source stored twice", mapping: "{\"a\xff\":\"x\",\"a\xff\":\"y\"}"},
		{name: "high surrogate in a source", mapping: `{"a\ud800":"x"}`},
		{name: "high surrogate in a target", mapping: `{"a":"x\ud800"}`},
		{name: "high surrogate before a character", mapping: `{"a":"\ud800x"}`},
		{name: "high surrogate before another escape", mapping: `{"a":"\ud800\u0041"}`},
		{name: "high surrogate before an escaped backslash", mapping: `{"a":"\ud800\\udc00"}`},
		{name: "two high surrogates", mapping: `{"a":"\ud800\ud800"}`},
		{name: "low surrogate", mapping: `{"a":"x\udc00"}`},
		{name: "low surrogate before a high one", mapping: `{"a":"\udc00\ud800"}`},
		{name: "uppercase surrogate escape", mapping: `{"a":"\uD83D"}`},
		{name: "surrogate after an escaped backslash", mapping: `{"a":"\\\ud800"}`},
		{name: "surrogate beside the replacement character", mapping: `{"a\ufffd":"x\ud800"}`},
		{
			name:    "replacement character as written",
			mapping: "{\"a\uFFFD\":\"x\uFFFD\"}",
			want:    map[string]string{"a\uFFFD": "x\uFFFD"},
		},
		{
			name:    "replacement character escaped",
			mapping: `{"a\ufffd":"x\uFFFD"}`,
			want:    map[string]string{"a\uFFFD": "x\uFFFD"},
		},
		{
			name:    "surrogate pair",
			mapping: `{"a\ud83d\ude00":"x\uD83D\uDE00"}`,
			want:    map[string]string{"a\U0001F600": "x\U0001F600"},
		},
		{
			name:    "character outside the basic plane as written",
			mapping: "{\"a\U0001F600\":\"x\"}",
			want:    map[string]string{"a\U0001F600": "x"},
		},
		{
			name:    "escaped backslash before the letters of a surrogate escape",
			mapping: `{"a":"\\ud800"}`,
			want:    map[string]string{"a": `\ud800`},
		},
		{
			name:    "other escapes",
			mapping: `{"a\u0041\n":"\"\\\/\u00e9"}`,
			want:    map[string]string{"aA\n": `"\/` + "\u00e9"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var req startRequest
			err := json.Unmarshal([]byte(`{"namespaceMapping":`+tt.mapping+`}`), &req)
			if tt.want == nil {
				require.EqualError(t, err, "namespaceMapping: a name is not valid Unicode")

				return
			}

			require.NoError(t, err)
			assert.Equal(t, namespaceMapping(tt.want), req.NamespaceMapping)
		})
	}
}

// startOutcome is what one POST /start left behind on a fresh ACTIVE tenure.
type startOutcome struct {
	// code and response are the /start answer.
	code     int
	response []byte
	// checkpoints are the checkpoints sent to the target: the start
	// checkpoint and any the launched migration saved after it.
	checkpoints []bson.Raw
	// launched reports whether the clone began.
	launched bool
	// state and mapping are the pipeline's own view after the request.
	state   pcsm.State
	mapping map[string]string
	// status is the /status answer after the request.
	status []byte
}

// postStart sends body to /start through the handler of a server whose tenure
// is open, then reads /status. The clusters are mocked: the target records and
// acknowledges every checkpoint, the source holds the clone at its first
// command.
func postStart(t *testing.T, body string) startOutcome {
	t.Helper()

	var out startOutcome

	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		issued := make(chan bson.Raw, 4)
		release := make(chan struct{})
		close(release) // Acknowledge the start checkpoint at once.
		cloneCalled := make(chan struct{}, 1)
		target := gatedStartTarget(t, ctx, issued, release, false)
		source := mockedTarget(t, &event.CommandMonitor{Started: func(ctx context.Context, e *event.CommandStartedEvent) {
			if e.CommandName == "appendOplogNote" {
				cloneCalled <- struct{}{}
				<-ctx.Done()
			}
		}}, bson.D{{"ok", 0}, {"errmsg", "end test clone"}})
		t.Cleanup(func() { require.NoError(t, source.Disconnect(t.Context())) })

		s := &server{
			cfg:           &config.Config{RecoveryCheckpointInterval: time.Hour},
			sourceCluster: source,
			targetCluster: target,
			instance:      &ha.Instance{},
		}
		s.observeHolding(ctx, ha.Holding{Held: true, Term: 2})
		synctest.Wait()
		tn := currentTenure(s)
		require.NotNil(t, tn)
		require.True(t, tn.isReady())
		require.Empty(t, issued, "no checkpoint before the request")

		// The mock deployment's response queue is not safe for concurrent
		// operations. Instance reads use a separate mock connection.
		emptyInstances := emptyCursor(config.PCSMDatabase + "." + config.InstancesCollection)
		instances := mockedTarget(t, nil, emptyInstances, emptyInstances)
		t.Cleanup(func() { require.NoError(t, instances.Disconnect(t.Context())) })
		api := &server{cfg: s.cfg, tenure: tn, targetCluster: instances, instance: s.instance}

		rec := httptest.NewRecorder()
		api.HandleStart(rec, httptest.NewRequestWithContext(ctx, http.MethodPost, "/start", strings.NewReader(body)))
		synctest.Wait()
		out.code = rec.Code
		out.response = rec.Body.Bytes()
		for len(issued) != 0 {
			out.checkpoints = append(out.checkpoints, <-issued)
		}
		out.launched = len(cloneCalled) != 0

		pipelineStatus := tn.pipeline.Status(ctx)
		out.state = pipelineStatus.State
		out.mapping = pipelineStatus.NamespaceMapping

		rec = httptest.NewRecorder()
		api.HandleStatus(rec, httptest.NewRequestWithContext(ctx, http.MethodGet, "/status", nil))
		require.Equal(t, http.StatusOK, rec.Code)
		out.status = rec.Body.Bytes()

		s.observeHolding(ctx, ha.Holding{})
	})

	return out
}

func TestHandleStartRefusesMalformedNamespaceMapping(t *testing.T) {
	t.Parallel()

	const notObject = "namespaceMapping: not an object"
	const notString = `namespaceMapping: entry "a" is not a string`

	for _, tt := range []struct {
		name   string
		body   string
		reason string
	}{
		{name: "null", body: `{"namespaceMapping": null}`, reason: notObject},
		{name: "string", body: `{"namespaceMapping": "a=b"}`, reason: notObject},
		{name: "null entry", body: `{"namespaceMapping": {"a": null}}`, reason: notString},
		{name: "number entry", body: `{"namespaceMapping": {"a": 1}}`, reason: notString},
		{
			name:   "null with a destructive resolution",
			body:   `{"nsCollisionResolution":"dropDbs","namespaceMapping":null}`,
			reason: notObject,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out := postStart(t, tt.body)

			assert.Equal(t, http.StatusBadRequest, out.code)
			assert.Contains(t, string(out.response), tt.reason, "the answer names what the body got wrong")
			assert.Empty(t, out.checkpoints, "a malformed body must not save a start checkpoint")
			assert.False(t, out.launched, "a malformed body must not launch the clone")
			assert.Equal(t, pcsm.State(pcsm.StateIdle), out.state)
		})
	}
}

// A body that holds the mapping more than once would start the migration with
// whichever came last, or with none. It is refused as malformed, under every
// spelling the decoder reads the field from.
func TestHandleStartRefusesRepeatedNamespaceMapping(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		body string
	}{
		{name: "the second empty", body: `{"namespaceMapping":{"a":"x"},"namespaceMapping":{}}`},
		{name: "the first empty", body: `{"namespaceMapping":{},"namespaceMapping":{"a":"x"}}`},
		{name: "the second another", body: `{"namespaceMapping":{"a":"x"},"namespaceMapping":{"a":"y"}}`},
		{name: "the same", body: `{"namespaceMapping":{"a":"x"},"namespaceMapping":{"a":"x"}}`},
		{
			name: "around another field",
			body: `{"namespaceMapping":{"a":"x"},"nsCollisionResolution":"dropDbs","namespaceMapping":{}}`,
		},
		{name: "the second capitalized", body: `{"namespaceMapping":{"a":"x"},"NamespaceMapping":{}}`},
		{name: "the first in uppercase", body: `{"NAMESPACEMAPPING":{"a":"x"},"namespaceMapping":{}}`},
		{name: "neither spelling the field's own", body: `{"NamespaceMapping":{"a":"x"},"namespacemapping":{"a":"y"}}`},
		{name: "the second escaped", body: `{"namespaceMapping":{"a":"x"},"\u006eamespaceMapping":{}}`},
		{name: "the second with a folded letter", body: "{\"namespaceMapping\":{\"a\":\"x\"},\"name\u017fpaceMapping\":{}}"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out := postStart(t, tt.body)

			assert.Equal(t, http.StatusBadRequest, out.code)
			assert.Contains(t, string(out.response), `field "namespaceMapping" is repeated`,
				"the answer names what the body got wrong")
			assert.Empty(t, out.checkpoints, "a body with two mappings must not save a start checkpoint")
			assert.False(t, out.launched, "a body with two mappings must not launch the clone")
			assert.Equal(t, pcsm.State(pcsm.StateIdle), out.state)
			assert.Nil(t, out.mapping)
		})
	}
}

// A mapping name the decoder would read as another one is refused as
// malformed (see TestStartRequestRefusesNamespaceMappingNameItCannotRepresent).
func TestHandleStartRefusesNamespaceMappingNameItCannotRepresent(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		body string
	}{
		{name: "invalid byte in a source", body: "{\"namespaceMapping\":{\"a\xff\":\"x\"}}"},
		{name: "invalid byte in a target", body: "{\"namespaceMapping\":{\"a\":\"x\xff\"}}"},
		{name: "unpaired surrogate in a source", body: `{"namespaceMapping":{"a\ud800":"x"}}`},
		{name: "unpaired surrogate in a target", body: `{"namespaceMapping":{"a":"x\udc00"}}`},
		{
			name: "unpaired surrogate with a destructive resolution",
			body: `{"nsCollisionResolution":"dropDbs","namespaceMapping":{"a":"x","b":"\ud800y"}}`,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out := postStart(t, tt.body)

			assert.Equal(t, http.StatusBadRequest, out.code)
			assert.Contains(t, string(out.response), "namespaceMapping: a name is not valid Unicode",
				"the answer names what the body got wrong")
			assert.Empty(t, out.checkpoints, "a malformed body must not save a start checkpoint")
			assert.False(t, out.launched, "a malformed body must not launch the clone")
			assert.Equal(t, pcsm.State(pcsm.StateIdle), out.state)
			assert.Nil(t, out.mapping)
		})
	}
}

func TestHandleStartRefusedNamespaceMappingAnswersNotOk(t *testing.T) {
	t.Parallel()

	out := postStart(t, `{"namespaceMapping": {"a": "admin"}}`)

	assert.Equal(t, http.StatusOK, out.code)
	var response startResponse
	require.NoError(t, json.Unmarshal(out.response, &response))
	assert.False(t, response.Ok)
	assert.Contains(t, response.Err, "invalid namespace mapping")
	assert.Empty(t, out.checkpoints, "a refused mapping must not save a start checkpoint")
	assert.False(t, out.launched, "a refused mapping must not launch the clone")
	assert.Equal(t, pcsm.State(pcsm.StateIdle), out.state)
}

func TestHandleStartAndStatusNamespaceMapping(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		body string
		want map[string]string
	}{
		{name: "absent field", body: `{"includeNamespaces": ["a.*"]}`},
		{name: "empty object", body: `{"namespaceMapping": {}}`},
		{name: "mapping", body: `{"namespaceMapping": {"a": "x", "b": "y"}}`, want: map[string]string{"a": "x", "b": "y"}},
		{
			name: "repeated source keeps the last target",
			body: `{"namespaceMapping": {"a": "x", "a": "y"}}`, want: map[string]string{"a": "y"},
		},
		{
			name: "field once under another spelling",
			body: `{"NamespaceMapping": {"a": "x"}}`, want: map[string]string{"a": "x"},
		},
		{
			name: "another field twice",
			body: `{"includeNamespaces": ["b.*"], "namespaceMapping": {"a": "x"}, "includeNamespaces": ["a.*"]}`,
			want: map[string]string{"a": "x"},
		},
		{
			name: "replacement character the caller wrote",
			body: "{\"namespaceMapping\": {\"a\uFFFD\": \"x\\ufffd\"}}",
			want: map[string]string{"a\uFFFD": "x\uFFFD"},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out := postStart(t, tt.body)

			require.Equal(t, http.StatusOK, out.code)
			var response startResponse
			require.NoError(t, json.Unmarshal(out.response, &response))
			require.True(t, response.Ok, response.Err)
			require.NotEmpty(t, out.checkpoints)
			assert.True(t, out.launched, "an acknowledged start must launch the clone")
			assert.Equal(t, pcsm.State(pcsm.StateRunning), out.state)

			var status map[string]json.RawMessage
			require.NoError(t, json.Unmarshal(out.status, &status))
			require.JSONEq(t, `"running"`, string(status["state"]))

			if tt.want == nil {
				assert.Nil(t, out.mapping)
				for _, checkpoint := range out.checkpoints {
					assert.True(t, checkpoint.Lookup("nsMapping").IsZero(), "a migration without a mapping must not save one")
				}
				assert.NotContains(t, status, "namespaceMapping")

				return
			}

			assert.Equal(t, tt.want, out.mapping)
			for _, checkpoint := range out.checkpoints {
				var saved map[string]string
				require.NoError(t, checkpoint.Lookup("nsMapping").Unmarshal(&saved))
				assert.Equal(t, tt.want, saved)
			}
			require.Contains(t, status, "namespaceMapping")
			var reported map[string]string
			require.NoError(t, json.Unmarshal(status["namespaceMapping"], &reported))
			assert.Equal(t, tt.want, reported)
		})
	}
}

// TestIdleStatusOmitsNamespaceMapping pins that the idle /status answer, sent
// after a refused start, carries no mapping.
func TestIdleStatusOmitsNamespaceMapping(t *testing.T) {
	t.Parallel()

	out := postStart(t, `{"namespaceMapping": {"a": "admin"}}`)

	var status map[string]json.RawMessage
	require.NoError(t, json.Unmarshal(out.status, &status))
	require.JSONEq(t, `"idle"`, string(status["state"]))
	assert.NotContains(t, status, "namespaceMapping")
}

func TestFinalizationResponseTargetNamespace(t *testing.T) {
	t.Parallel()

	res := makeFinalizationResponse(&pcsm.FinalizeStatus{
		Completed: true,
		UnsuccessfulIndexes: []catalog.UnsuccessfulIndex{
			{Namespace: "a.c", TargetNamespace: "x.c", Name: "i_1", Type: catalog.IndexFailed, Reason: "mapped"},
			{Namespace: "b.c", Name: "j_1", Type: catalog.IndexFailed, Reason: "same name"},
		},
	})

	data, err := json.Marshal(res)
	require.NoError(t, err)

	var decoded struct {
		UnsuccessfulIndexes []map[string]any `json:"unsuccessfulIndexes"`
	}
	require.NoError(t, json.Unmarshal(data, &decoded))
	require.Len(t, decoded.UnsuccessfulIndexes, 2)

	mapped, same := decoded.UnsuccessfulIndexes[0], decoded.UnsuccessfulIndexes[1]
	assert.Equal(t, "a.c", mapped["namespace"])
	assert.Equal(t, "x.c", mapped["targetNamespace"])
	assert.Equal(t, "b.c", same["namespace"])
	assert.NotContains(t, same, "targetNamespace")
}
