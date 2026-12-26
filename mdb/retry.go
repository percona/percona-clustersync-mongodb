package mdb

import (
	"context"
	"strconv"
	"time"

	"github.com/percona/percona-clustersync-mongodb/errors"
	"github.com/percona/percona-clustersync-mongodb/log"
)

const (
	// DefaultRetryInterval is the default interval for retrying transient errors.
	DefaultRetryInterval = 5 * time.Second
	// DefaultMaxRetries is the default maximum number of attempts for transient errors.
	DefaultMaxRetries = 3

	// backoffFactor multiplies the delay after each failed attempt.
	backoffFactor = 2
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

// RunWithRetryVal is the value-returning variant of RunWithRetry. It runs fn
// under the same transient-error retry logic and returns fn's value on success.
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

		return inner
	}, retryInterval, maxRetries)

	return result, err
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

	for attempt := 1; ; attempt++ {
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

		attempts := strconv.Itoa(attempt)
		if !unlimited {
			attempts += "/" + strconv.Itoa(maxRetries)
		}

		log.Ctx(ctx).Warnf("Retryable error (attempt %s): %v, retrying in %s", attempts, err, delay)

		if !unlimited && attempt >= maxRetries {
			return errors.New("max retries exhausted")
		}

		err = waitRetry(ctx, delay)
		if err != nil {
			return err
		}

		delay = min(delay*backoffFactor, maxDelay)
	}
}

func waitRetry(ctx context.Context, delay time.Duration) error {
	select {
	case <-time.After(delay):
		return nil
	case <-ctx.Done():
		return errors.Wrap(ctx.Err(), "retry wait")
	}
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

			currentInterval *= backoffFactor
		}
	}

	return err
}
