package util

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
)

func TestParseDuration_OverflowRejected(t *testing.T) {
	// Before the guard, time.Duration(number)*multiplier silently wrapped: "9223372036854775807d"
	// became -24h and a 1000000000-day delay collapsed into a small negative duration. Both must
	// now be rejected instead of producing a representable-looking one-day delay.
	for _, input := range []string{
		"9223372036854775807d",
		"9223372036854775807 days",
		"1000000000d",
		"106752d", // First day count that overflows the int64 nanosecond range
		"9223372036854775807h",
		"9223372036854775807m",
		"9223372036854775807s",
	} {
		_, err := ParseDuration(input)
		require.ErrorIs(t, err, ErrDurationTooLarge, "input %q must be rejected", input)
	}
}

func TestParseDuration_LargestRepresentableAccepted(t *testing.T) {
	// The largest value that still fits must keep working exactly.
	d, err := ParseDuration("106751d")
	require.NoError(t, err)
	require.Equal(t, time.Duration(106751)*(24*time.Hour), d)

	d, err = ParseDuration("9223372036854775807ns") // time.ParseDuration path
	require.NoError(t, err)
	require.Equal(t, time.Duration(1<<63-1), d)
}

func TestParseFutureTime_HugeDelayRejected(t *testing.T) {
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	for _, input := range []string{
		"9223372036854775807d",
		"1000000000 days",
		"9223372036854775807h",
	} {
		_, err := ParseFutureTime(input, now)
		require.True(t, errors.Is(err, ErrDurationTooLarge), "input %q: want ErrDurationTooLarge, got %v", input, err)
	}
}

func TestParseFutureTime_UnixTimestampOutOfRangeRejected(t *testing.T) {
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	// A Unix second beyond time.Time's representable range must not wrap into a near-future time.
	_, err := parseUnixTime("9223372036854775807", now)
	require.ErrorIs(t, err, ErrDurationTooLarge)

	// The largest representable second still parses and round-trips.
	largest := maxUnixSecond
	got, err := parseUnixTime(strconv.FormatInt(largest, 10), now)
	require.NoError(t, err)
	require.Equal(t, largest, got.Unix())
}

func TestParseFutureTime_OverflowDoesNotLookLikeOneDay(t *testing.T) {
	// Regression: the overflowing delay must never resolve to a trigger about a day from now,
	// which the wrapped -24h/+short-duration arithmetic used to accept.
	now := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	_, err := ParseFutureTime("9223372036854775807d", now)
	require.Error(t, err)

	// A legitimate one-day delay still works and lands exactly 24h out.
	trigger, err := ParseFutureTime("1d", now)
	require.NoError(t, err)
	require.Equal(t, now.Add(24*time.Hour).Unix(), trigger.Unix())
}
