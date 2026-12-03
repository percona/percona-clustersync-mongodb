package main //nolint:testpackage // Exercise the start command, the /start handler and its tenure together.

import (
	"context"
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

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

// startOutcome is what one POST /start left behind on a fresh ACTIVE tenure.
type startOutcome struct {
	// code and response are the /start answer.
	code     int
	response []byte
	// checkpoints are the checkpoints sent to the target: the start
	// checkpoint and any the launched run saved after it.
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
			membership:    &ha.Membership{},
		}
		s.observeOwnership(ctx, ha.Ownership{Held: true, Term: 2})
		synctest.Wait()
		tn := currentTenure(s)
		require.NotNil(t, tn)
		require.True(t, tn.isReady())
		require.Empty(t, issued, "no checkpoint before the request")

		// The mock deployment's response queue is not safe for concurrent
		// operations. Membership reads use a separate mock connection.
		emptyMembers := emptyCursor(config.PCSMDatabase + "." + config.MembersCollection)
		members := mockedTarget(t, nil, emptyMembers, emptyMembers)
		t.Cleanup(func() { require.NoError(t, members.Disconnect(t.Context())) })
		api := &server{cfg: s.cfg, tenure: tn, targetCluster: members, membership: s.membership}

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

		s.observeOwnership(ctx, ha.Ownership{})
	})

	return out
}

func TestHandleStartRefusesMalformedNamespaceMapping(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		body string
	}{
		{name: "null", body: `{"namespaceMapping": null}`},
		{name: "string", body: `{"namespaceMapping": "a=b"}`},
		{name: "null entry", body: `{"namespaceMapping": {"a": null}}`},
		{name: "number entry", body: `{"namespaceMapping": {"a": 1}}`},
		{name: "null with a destructive resolution", body: `{"nsCollisionResolution":"dropDbs","namespaceMapping":null}`},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			out := postStart(t, tt.body)

			assert.Equal(t, http.StatusBadRequest, out.code)
			assert.Empty(t, out.checkpoints, "a malformed body must not save a start checkpoint")
			assert.False(t, out.launched, "a malformed body must not launch the clone")
			assert.Equal(t, pcsm.State(pcsm.StateIdle), out.state)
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
					assert.True(t, checkpoint.Lookup("nsMapping").IsZero(), "a run without a mapping must not save one")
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
