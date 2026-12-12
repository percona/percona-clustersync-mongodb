package main //nolint:testpackage

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/percona/percona-clustersync-mongodb/ha"
)

func TestActiveInstanceAddr(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		instances []groupInstance
		want      string
	}{
		{
			name: "returns active host:port",
			instances: []groupInstance{
				{InstanceID: "a", Host: "host-a", Port: 2242, Role: ha.RoleStandby},
				{InstanceID: "b", Host: "host-b", Port: 2243, Role: ha.RoleActive},
			},
			want: "host-b:2243",
		},
		{
			name: "empty when no active instance",
			instances: []groupInstance{
				{InstanceID: "a", Host: "host-a", Port: 2242, Role: ha.RoleStandby},
			},
			want: "",
		},
		{
			name:      "empty when no instances",
			instances: nil,
			want:      "",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env := &ResponseEnvelope{Group: groupInfo{Instances: tt.instances}}
			assert.Equal(t, tt.want, activeInstanceAddr(env))
		})
	}
}

func TestActiveInstanceAddrNilEnvelope(t *testing.T) {
	t.Parallel()

	// A single-instance deployment has no envelope; the helper must be nil-safe.
	assert.Empty(t, activeInstanceAddr(nil))
}

func TestEnvelopeJSONShape(t *testing.T) {
	t.Parallel()

	env := &ResponseEnvelope{
		Me:   meInfo{InstanceID: "pcsm-xyz"},
		Role: ha.RoleStandby,
		Group: groupInfo{
			Name: "default",
			Term: 7,
			Instances: []groupInstance{
				{InstanceID: "pcsm-abc", Host: "host-2", Port: 2242, Role: ha.RoleActive},
				{InstanceID: "pcsm-xyz", Host: "host-1", Port: 2242, Role: ha.RoleStandby},
			},
		},
	}

	data, err := json.Marshal(startResponse{ResponseEnvelope: env, Ok: true})
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(data, &decoded))

	// Top-level me/role/group present alongside the endpoint payload.
	assert.Contains(t, decoded, "me")
	assert.Contains(t, decoded, "role")
	assert.Contains(t, decoded, "group")
	assert.Equal(t, true, decoded["ok"])
	assert.Equal(t, "STANDBY", decoded["role"])

	me, ok := decoded["me"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "pcsm-xyz", me["instanceId"])

	group, ok := decoded["group"].(map[string]any)
	require.True(t, ok)
	assert.Equal(t, "default", group["name"])
	assert.InDelta(t, float64(7), group["term"], 0)

	instances, ok := group["members"].([]any)
	require.True(t, ok)
	assert.Len(t, instances, 2)
}

func TestEnvelopeOmittedForSingleNode(t *testing.T) {
	t.Parallel()

	// A nil envelope must keep the response byte-identical to the pre-HA API.
	data, err := json.Marshal(startResponse{Ok: true})
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(data, &decoded))

	assert.NotContains(t, decoded, "me")
	assert.NotContains(t, decoded, "role")
	assert.NotContains(t, decoded, "group")
	assert.Equal(t, true, decoded["ok"])
}

// TestResponseEnvelopeRoundTrip guards the CLI decode path: encoding/json
// cannot decode into an embedded pointer to an unexported struct, so the
// envelope type must stay exported. Only decoding exercises this.
func TestResponseEnvelopeRoundTrip(t *testing.T) {
	t.Parallel()

	orig := statusResponse{
		ResponseEnvelope: &ResponseEnvelope{
			Me:   meInfo{InstanceID: "pcsm-xyz"},
			Role: ha.RoleStandby,
			Group: groupInfo{
				Name: "default",
				Term: 3,
				Instances: []groupInstance{
					{InstanceID: "pcsm-abc", Host: "host-2", Port: 2242, Role: ha.RoleActive},
				},
			},
		},
		Ok:    true,
		State: "running",
	}

	data, err := json.Marshal(orig)
	require.NoError(t, err)

	// This is exactly what the CLI client does; it errored before the envelope
	// type was exported.
	var decoded statusResponse
	require.NoError(t, json.Unmarshal(data, &decoded))

	require.NotNil(t, decoded.ResponseEnvelope)
	assert.Equal(t, "pcsm-xyz", decoded.Me.InstanceID)
	assert.Equal(t, ha.RoleStandby, decoded.Role)
	assert.Equal(t, "default", decoded.Group.Name)
	assert.Len(t, decoded.Group.Instances, 1)
	assert.True(t, decoded.Ok)
}

func TestNotActiveResponseJSONShape(t *testing.T) {
	t.Parallel()

	na := notActiveResponse{
		ResponseEnvelope: &ResponseEnvelope{
			Me:   meInfo{InstanceID: "pcsm-xyz"},
			Role: ha.RoleStandby,
			Group: groupInfo{
				Instances: []groupInstance{
					{InstanceID: "pcsm-abc", Host: "host-2", Port: 2242, Role: ha.RoleActive},
				},
			},
		},
		Ok:      false,
		Err:     "not_active",
		Message: "This instance is STANDBY. Active is running on host-2:2242.",
	}

	data, err := json.Marshal(na)
	require.NoError(t, err)

	var decoded map[string]any
	require.NoError(t, json.Unmarshal(data, &decoded))

	assert.Equal(t, "not_active", decoded["error"])
	assert.Equal(t, false, decoded["ok"])
	assert.Contains(t, decoded["message"], "host-2:2242")
	assert.Contains(t, decoded, "group")
}
