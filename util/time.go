package util

import (
	"errors"
	"github.com/olebedev/when"
	"regexp"
	"strconv"
	"strings"
	"time"
)

var (
	errInvalidDuration  = errors.New("unable to parse duration")
	errTimeInPast       = errors.New("time is in the past")
	ErrDurationTooLarge = errors.New("duration overflows the representable time range")
	durationStrRegex    = regexp.MustCompile(`(?i)^(\d+)\s*(d|days?|h|hours?|m|mins?|minutes?|s|secs?|seconds?)$`)
)

const (
	timestampFormat = "2006-01-02T15:04:05.999Z07:00" // Like RFC3339, but with milliseconds
)

// FormatTime formats a time.Time in a RFC339-like format that includes milliseconds
func FormatTime(t time.Time) string {
	return t.Format(timestampFormat)
}

// ParseFutureTime parses a date/time string to a time.Time. It supports unix timestamps, durations
// and natural language dates
func ParseFutureTime(s string, now time.Time) (time.Time, error) {
	s = strings.TrimSpace(s)
	t, err := parseUnixTime(s, now)
	if err == nil {
		return t, nil
	}
	var overflow error
	if errors.Is(err, ErrDurationTooLarge) {
		overflow = err
	}
	t, err = parseFromDuration(s, now)
	if err == nil {
		return t, nil
	}
	if errors.Is(err, ErrDurationTooLarge) {
		overflow = err
	}
	t, err = parseRFC3339Time(s, now)
	if err == nil {
		return t, nil
	} else if errors.Is(err, errTimeInPast) {
		return time.Time{}, err // Well-formed but expired; do not let the natural-language parser reinterpret it
	}
	t, err = parseNaturalTime(s, now)
	if err == nil {
		return t, nil
	}
	// Preserve an overflow error from an earlier parser so callers can distinguish "unrepresentable
	// trigger time" from a genuinely unparseable string (see ParseDuration's overflow guard).
	if overflow != nil {
		return time.Time{}, overflow
	}
	return time.Time{}, errInvalidDuration
}

// parseRFC3339Time is a parser for time formated following RFC 3339
func parseRFC3339Time(s string, now time.Time) (time.Time, error) {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		return time.Time{}, errInvalidDuration
	}
	if !t.After(now) {
		return time.Time{}, errTimeInPast
	}
	return t, nil
}

// ParseDuration is like time.ParseDuration, except that it also understands days (d), which
// translates to 24 hours, e.g. "2d" or "20h".
func ParseDuration(s string) (time.Duration, error) {
	d, err := time.ParseDuration(s)
	if err == nil {
		return d, nil
	}
	matches := durationStrRegex.FindStringSubmatch(s)
	if matches != nil {
		number, err := strconv.ParseInt(matches[1], 10, 64)
		if err != nil {
			return 0, errInvalidDuration
		}
		var multiplier time.Duration
		switch unit := matches[2][0:1]; unit {
		case "d":
			multiplier = 24 * time.Hour
		case "h":
			multiplier = time.Hour
		case "m":
			multiplier = time.Minute
		case "s":
			multiplier = time.Second
		default:
			return 0, errInvalidDuration
		}
		// Guard the int64 nanosecond multiplication explicitly: without this check a value such
		// as "9223372036854775807d" silently wrapped into a small (even negative) duration and was
		// accepted as a one-day delay. The regex only matches non-negative numbers, so only the
		// upper bound can trip.
		if number > int64(maxRepresentableDuration)/int64(multiplier) {
			return 0, ErrDurationTooLarge
		}
		return time.Duration(number) * multiplier, nil
	}
	return 0, errInvalidDuration
}

// FormatDuration formats a time.Duration into a human-readable string, e.g. "2d", "20h", "30m", "40s".
// It rounds to the largest unit that is not zero, thereby effectively rounding down.
func FormatDuration(d time.Duration) string {
	if d >= 24*time.Hour {
		return strconv.Itoa(int(d/(24*time.Hour))) + "d"
	}
	if d >= time.Hour {
		return strconv.Itoa(int(d/time.Hour)) + "h"
	}
	if d >= time.Minute {
		return strconv.Itoa(int(d/time.Minute)) + "m"
	}
	if d >= time.Second {
		return strconv.Itoa(int(d/time.Second)) + "s"
	}
	return "0s"
}

func parseFromDuration(s string, now time.Time) (time.Time, error) {
	d, err := ParseDuration(s)
	if err != nil {
		return time.Time{}, err
	}
	return addRepresentable(now, d)
}

func parseUnixTime(s string, now time.Time) (time.Time, error) {
	t, err := strconv.ParseInt(s, 10, 64)
	if err != nil {
		return time.Time{}, err
	} else if t < now.Unix() {
		return time.Time{}, errInvalidDuration
	}
	return unixRepresentable(t)
}

// addRepresentable adds d to now and rejects results outside the range that can be stored as a
// Unix second timestamp, so an overflowing delay cannot collapse into a near-future trigger time.
func addRepresentable(now time.Time, d time.Duration) (time.Time, error) {
	t := now.Add(d)
	return unixRepresentable(t.Unix())
}

const (
	// maxRepresentableDuration is the largest time.Duration that stays inside Go's int64
	// nanosecond range (time.Duration itself is an int64 nanosecond count).
	maxRepresentableDuration time.Duration = 1<<63 - 1

	// From time.Time's internal bounds (see Go's time package): the wall field covers roughly
	// 292 years around the Unix epoch. Second timestamps outside these bounds cannot be mapped
	// to a well-defined time.Time.
	minUnixSecond int64 = -(1 << 63) / int64(time.Second)
	maxUnixSecond int64 = (1<<63 - 1) / int64(time.Second)
)

// unixRepresentable rejects timestamps that time.Unix cannot represent as a well-defined
// time.Time, so an overflowing delay cannot collapse into a near-future trigger time.
func unixRepresentable(sec int64) (time.Time, error) {
	// time.Unix accepts any int64 second, but the resulting time.Time cannot represent dates
	// beyond its ~292-year wall-clock range; cap at the documented bounds.
	if sec < minUnixSecond || sec > maxUnixSecond {
		return time.Time{}, ErrDurationTooLarge
	}
	return time.Unix(sec, 0).UTC(), nil
}

func parseNaturalTime(s string, now time.Time) (time.Time, error) {
	r, err := when.EN.Parse(s, now) // returns "nil, nil" if no matches!
	if err != nil || r == nil {
		return time.Time{}, errInvalidDuration
	} else if r.Time.After(now) {
		return r.Time, nil
	}
	// Hack: If the time is parsable, but not in the future,
	// simply append "tomorrow, " to it.
	r, err = when.EN.Parse("tomorrow, "+s, now) // returns "nil, nil" if no matches!
	if err != nil || r == nil {
		return time.Time{}, errInvalidDuration
	} else if r.Time.After(now) {
		return r.Time, nil
	}
	return time.Time{}, errInvalidDuration
}
