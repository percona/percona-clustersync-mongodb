package main

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/percona/percona-clustersync-mongodb/config"
	"github.com/percona/percona-clustersync-mongodb/pcsm/authsync"
)

func TestResolveStartOptionsUsersAndRoles(t *testing.T) {
	t.Parallel()

	ptr := func(s string) *string { return &s }
	yes, no := true, false

	tests := []struct {
		name     string
		cfg      config.Config
		params   startRequest
		enabled  bool
		interval time.Duration
		wantErr  string
	}{
		{
			name: "disabled by default",
		},
		{
			name:    "enabled by the server environment",
			cfg:     config.Config{SyncUsersAndRoles: true, UsersAndRolesSyncInterval: time.Minute},
			enabled: true, interval: time.Minute,
		},
		{
			name:    "enabled by the request",
			params:  startRequest{SyncUsersAndRoles: &yes, UsersAndRolesSyncInterval: ptr("5s")},
			enabled: true, interval: 5 * time.Second,
		},
		{
			name:   "the request overrides the server environment",
			cfg:    config.Config{SyncUsersAndRoles: true},
			params: startRequest{SyncUsersAndRoles: &no},
		},
		{
			name:    "an unparsable interval is rejected",
			params:  startRequest{SyncUsersAndRoles: &yes, UsersAndRolesSyncInterval: ptr("often")},
			wantErr: "invalid usersAndRolesSyncInterval value: often",
		},
		{
			name:    "an interval below the minimum is rejected",
			params:  startRequest{SyncUsersAndRoles: &yes, UsersAndRolesSyncInterval: ptr("10ms")},
			wantErr: "usersAndRolesSyncInterval must be at least 1s",
		},
		{
			name:    "a server environment interval below the minimum is rejected",
			cfg:     config.Config{UsersAndRolesSyncInterval: time.Millisecond},
			wantErr: "usersAndRolesSyncInterval must be at least 1s",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			opts, err := resolveStartOptions(&tt.cfg, tt.params)
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.enabled, opts.SyncUsersAndRoles)
			assert.Equal(t, authsync.Options{Interval: tt.interval}, opts.UsersAndRoles)
		})
	}
}

func TestMakeUsersAndRolesResponse(t *testing.T) {
	t.Parallel()

	assert.Nil(t, makeUsersAndRolesResponse(nil), "omitted when the run does not sync")

	res := makeUsersAndRolesResponse(&authsync.Status{Users: 2, Roles: 1})
	assert.Equal(t, &statusUsersAndRolesResponse{Users: 2, Roles: 1}, res,
		"no time or error before the first pass")

	at := time.Date(2026, 11, 28, 12, 0, 0, 0, time.FixedZone("x", 3600))
	res = makeUsersAndRolesResponse(&authsync.Status{
		Users:         2,
		LastSyncTime:  at,
		UserConflicts: []string{"admin.root"},
		Err:           assert.AnError,
	})
	require.NotNil(t, res.LastSyncTime)
	assert.True(t, res.LastSyncTime.Equal(at))
	assert.Equal(t, time.UTC, res.LastSyncTime.Location())
	assert.Equal(t, []string{"admin.root"}, res.UserConflicts)
	assert.Equal(t, assert.AnError.Error(), res.Err)
}
