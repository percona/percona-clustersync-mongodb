package main //nolint:testpackage // Tests request resolution before pipeline startup.

import (
	"encoding/json"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/pcsm/catalog"
	"github.com/percona/percona-clustersync-mongodb/util"
)

func TestResolveStartOptionsNSCollisionResolution(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		body    string
		want    catalog.CollisionResolution
		wantErr string
	}{
		{name: "omitted is failDbs", body: `{}`, want: catalog.CollisionFailDatabases},
		{name: "failDbs", body: `{"nsCollisionResolution":"failDbs"}`, want: catalog.CollisionFailDatabases},
		{name: "dropDbs", body: `{"nsCollisionResolution":"dropDbs"}`, want: catalog.CollisionDropDatabases},
		{name: "dropColls", body: `{"nsCollisionResolution":"dropColls"}`, want: catalog.CollisionDropCollections},
		{
			name: "invalid", body: `{"nsCollisionResolution":"dropdbs"}`,
			wantErr: `invalid namespace collision resolution "dropdbs"`,
		},
		{
			name: "fail is not a value", body: `{"nsCollisionResolution":"fail"}`,
			wantErr: `invalid namespace collision resolution "fail"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var req startRequest
			require.NoError(t, json.Unmarshal([]byte(tt.body), &req))
			opts, err := resolveStartOptions(&config.Config{}, req)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}
			require.NoError(t, err)
			assert.Equal(t, tt.want, opts.NSCollisionResolution)
		})
	}
}

func TestStartCommandRejectsNSCollisionResolutionBeforeHTTP(t *testing.T) {
	t.Parallel()

	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		requests.Add(1)
		w.Header().Set("Content-Type", "application/json")
		assert.NoError(t, json.NewEncoder(w).Encode(startResponse{Ok: true}), "encode start response")
	}))
	defer srv.Close()

	addr, ok := srv.Listener.Addr().(*net.TCPAddr)
	require.True(t, ok)
	cmd := newStartCmd(&config.Config{Port: addr.Port})
	cmd.SetOut(io.Discard)
	cmd.SetErr(io.Discard)
	cmd.SetArgs([]string{"--ns-collision-resolution=dropAll"})
	err := util.CtxWithTimeout(t.Context(), 5*time.Second, cmd.ExecuteContext)

	require.ErrorContains(t, err, `invalid namespace collision resolution "dropAll"`)
	require.Zero(t, requests.Load())
}
