package main

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A value written after a space is not part of a flag's value: the shell
// hands it to the command as an argument of its own. Sent as it is, the
// migration would map, include or exclude the first value only, and replicate the rest
// by its defaults. The command refuses an argument before any HTTP request.
func TestStartCommandRejectsArgumentsBeforeHTTP(t *testing.T) {
	t.Parallel()

	for _, tt := range []struct {
		name string
		args []string
		// stray is the argument no flag takes.
		stray string
	}{
		{
			"second mapping pair",
			[]string{"--namespace-mapping", "orders=orders_copy", "billing=billing_copy"},
			"billing=billing_copy",
		},
		{"second include", []string{"--include-namespaces", "orders.*", "billing.*"}, "billing.*"},
		{"second exclude", []string{"--exclude-namespaces", "orders.tmp", "billing.tmp"}, "billing.tmp"},
		{"argument alone", []string{"orders=orders_copy"}, "orders=orders_copy"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			bodies, err := runStartCommand(t, tt.args...)

			assert.Empty(t, bodies, "the request was sent without %q", tt.stray)
			require.Error(t, err)
			assert.ErrorContains(t, err, tt.stray, "the error names the argument it refuses")
		})
	}
}
