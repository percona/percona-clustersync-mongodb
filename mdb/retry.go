package mdb

import (
	"context"
	"time"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
)

const (
	// DefaultRetryInterval is the default interval for retrying transient errors.
	DefaultRetryInterval = 5 * time.Second
	// DefaultMaxRetries is the default maximum number of attempts for transient errors.
	DefaultMaxRetries = 3
)

// RunWithRetry executes the provided function with retry logic for transient errors.
// It makes at most maxRetries attempts, with exponential backoff starting
// from retryInterval between attempts.
func RunWithRetry(
	ctx context.Context,
	fn func(context.Context) error,
	retryInterval time.Duration,
	maxRetries int,
) error {
	return runWithRetry(ctx, fn, retryInterval, maxRetries, IsTransient)
}

func runWithRetry(
	ctx context.Context,
	fn func(context.Context) error,
	retryInterval time.Duration,
	maxRetries int,
	shouldRetry func(error) bool,
) error {
	if retryInterval <= 0 || maxRetries <= 0 {
		return errors.New("retryInterval and maxRetries must be greater than zero")
	}

	var err error

	currentInterval := retryInterval

	for attempt := 1; attempt <= maxRetries; attempt++ {
		err = fn(ctx)
		if err == nil {
			return nil
		}

		if ctx.Err() != nil {
			return err
		}

		if !shouldRetry(err) {
			return err
		}

		if attempt < maxRetries {
			log.Ctx(ctx).Warnf("Transient error: %v, retry attempt %d retrying in %s",
				err, attempt, currentInterval)

			select {
			case <-time.After(currentInterval):
			case <-ctx.Done():
				return errors.Wrap(ctx.Err(), "retry wait")
			}

			currentInterval *= 2
		}
	}

	return err
}

// RunWithRetryVal is the value-returning variant of RunWithRetry. It runs fn
// under the same transient-error retry logic and returns fn's value on success.
//
//nolint:ireturn // Generic retry helper must return caller-selected value type.
func RunWithRetryVal[T any](
	ctx context.Context,
	fn func(context.Context) (T, error),
	retryInterval time.Duration,
	maxRetries int,
) (T, error) {
	var result T

	err := RunWithRetry(ctx, func(ctx context.Context) error {
		var inner error
		result, inner = fn(ctx)

		return inner //nolint:wrapcheck
	}, retryInterval, maxRetries)

	return result, err //nolint:wrapcheck
}

// RetryWithBackoff retries fn with exponential backoff. When maxRetries > 0 it
// stops after that many attempts. When maxRetries <= 0 it retries indefinitely
// until the context is canceled or isUnrecoverable classifies the error as
// permanent.
func RetryWithBackoff(
	ctx context.Context,
	fn func() error,
	isUnrecoverable func(error) bool,
	initialDelay time.Duration,
	maxDelay time.Duration,
	maxRetries int,
) error {
	delay := initialDelay
	unlimited := maxRetries <= 0

	for attempt := 1; unlimited || attempt <= maxRetries; attempt++ {
		err := fn()
		if err == nil {
			return nil
		}

		if ctx.Err() != nil {
			return err
		}

		if isUnrecoverable != nil && isUnrecoverable(err) {
			return err
		}

		if unlimited {
			log.Ctx(ctx).Warnf("Retryable error (attempt %d): %v, retrying in %s",
				attempt, err, delay)
		} else {
			log.Ctx(ctx).Warnf("Retryable error (attempt %d/%d): %v, retrying in %s",
				attempt, maxRetries, err, delay)
		}

		if unlimited || attempt < maxRetries {
			select {
			case <-time.After(delay):
			case <-ctx.Done():
				return errors.Wrap(ctx.Err(), "retry wait")
			}

			delay = min(delay*2, maxDelay) //nolint:mnd
		}
	}

	return errors.New("max retries exhausted")
}
