package cli

import (
	"fmt"
	"strconv"
	"strings"
	"time"
)

// Flag is the interface implemented by every command-line flag. It mirrors the subset of
// urfave/cli v2 used by ntfy.
type Flag interface {
	// Names returns the primary flag name followed by all aliases.
	Names() []string
	// IsSet reports whether the flag was present on the command line or supplied by an
	// environment variable / input source.
	IsSet() bool
	// Apply parses the flag's raw values into the context's value store.
	Apply(set map[string]flagValue) error
	// envVars returns the environment variables that can supply a default value.
	envVars() []string
}

type flagValue struct {
	str      string
	strSlice []string
	isSet    bool
}

func namesOf(name string, aliases []string) []string {
	return append([]string{name}, aliases...)
}

func envValue(envVars []string) (string, bool) {
	for _, env := range envVars {
		if v, ok := lookupEnv(env); ok {
			return v, true
		}
	}
	return "", false
}

// StringFlag is a string-valued command line flag.
type StringFlag struct {
	Name        string
	Aliases     []string
	Usage       string
	EnvVars     []string
	Value       string
	DefaultText string
	Required    bool
	Hidden      bool
	Destination *string
}

func (f *StringFlag) Names() []string { return namesOf(f.Name, f.Aliases) }
func (f *StringFlag) IsSet() bool     { return false }
func (f *StringFlag) envVars() []string {
	return f.EnvVars
}
func (f *StringFlag) Apply(set map[string]flagValue) error {
	v := f.Value
	if env, ok := envValue(f.EnvVars); ok {
		v = env
	}
	if existing, ok := set[f.Name]; ok && existing.isSet {
		v = existing.str
	}
	set[f.Name] = flagValue{str: v, isSet: set[f.Name].isSet}
	if f.Destination != nil {
		*f.Destination = v
	}
	return nil
}

// BoolFlag is a boolean command line flag.
type BoolFlag struct {
	Name        string
	Aliases     []string
	Usage       string
	EnvVars     []string
	Value       bool
	DefaultText string
	Destination *bool
}

func (f *BoolFlag) Names() []string   { return namesOf(f.Name, f.Aliases) }
func (f *BoolFlag) IsSet() bool       { return false }
func (f *BoolFlag) envVars() []string { return f.EnvVars }
func (f *BoolFlag) Apply(set map[string]flagValue) error {
	v := f.Value
	if env, ok := envValue(f.EnvVars); ok {
		parsed, err := strconv.ParseBool(env)
		if err != nil {
			return fmt.Errorf("invalid boolean value %q for flag --%s: %w", env, f.Name, err)
		}
		v = parsed
	}
	if existing, ok := set[f.Name]; ok && existing.isSet {
		parsed, err := strconv.ParseBool(existing.str)
		if err != nil {
			return err
		}
		v = parsed
	}
	set[f.Name] = flagValue{str: strconv.FormatBool(v), isSet: set[f.Name].isSet}
	if f.Destination != nil {
		*f.Destination = v
	}
	return nil
}

// IntFlag is an integer command line flag.
type IntFlag struct {
	Name        string
	Aliases     []string
	Usage       string
	EnvVars     []string
	Value       int
	DefaultText string
	Destination *int
}

func (f *IntFlag) Names() []string   { return namesOf(f.Name, f.Aliases) }
func (f *IntFlag) IsSet() bool       { return false }
func (f *IntFlag) envVars() []string { return f.EnvVars }
func (f *IntFlag) Apply(set map[string]flagValue) error {
	v := f.Value
	raw := strconv.Itoa(v)
	if env, ok := envValue(f.EnvVars); ok {
		raw = env
	}
	if existing, ok := set[f.Name]; ok && existing.isSet {
		raw = existing.str
	}
	parsed, err := strconv.Atoi(raw)
	if err != nil {
		return fmt.Errorf("invalid integer value %q for flag --%s: %w", raw, f.Name, err)
	}
	set[f.Name] = flagValue{str: raw, isSet: set[f.Name].isSet}
	if f.Destination != nil {
		*f.Destination = parsed
	}
	return nil
}

// Int64Flag is a 64-bit integer command line flag.
type Int64Flag struct {
	Name        string
	Aliases     []string
	Usage       string
	EnvVars     []string
	Value       int64
	DefaultText string
	Destination *int64
}

func (f *Int64Flag) Names() []string   { return namesOf(f.Name, f.Aliases) }
func (f *Int64Flag) IsSet() bool       { return false }
func (f *Int64Flag) envVars() []string { return f.EnvVars }
func (f *Int64Flag) Apply(set map[string]flagValue) error {
	v := f.Value
	raw := strconv.FormatInt(v, 10)
	if env, ok := envValue(f.EnvVars); ok {
		raw = env
	}
	if existing, ok := set[f.Name]; ok && existing.isSet {
		raw = existing.str
	}
	parsed, err := strconv.ParseInt(raw, 10, 64)
	if err != nil {
		return fmt.Errorf("invalid integer value %q for flag --%s: %w", raw, f.Name, err)
	}
	set[f.Name] = flagValue{str: raw, isSet: set[f.Name].isSet}
	if f.Destination != nil {
		*f.Destination = parsed
	}
	return nil
}

// DurationFlag is a time.Duration command line flag.
type DurationFlag struct {
	Name        string
	Aliases     []string
	Usage       string
	EnvVars     []string
	Value       time.Duration
	Destination *time.Duration
}

func (f *DurationFlag) Names() []string   { return namesOf(f.Name, f.Aliases) }
func (f *DurationFlag) IsSet() bool       { return false }
func (f *DurationFlag) envVars() []string { return f.EnvVars }
func (f *DurationFlag) Apply(set map[string]flagValue) error {
	v := f.Value
	raw := v.String()
	if env, ok := envValue(f.EnvVars); ok {
		raw = env
	}
	if existing, ok := set[f.Name]; ok && existing.isSet {
		raw = existing.str
	}
	parsed, err := time.ParseDuration(raw)
	if err != nil {
		return fmt.Errorf("invalid duration %q for flag --%s: %w", raw, f.Name, err)
	}
	set[f.Name] = flagValue{str: raw, isSet: set[f.Name].isSet}
	if f.Destination != nil {
		*f.Destination = parsed
	}
	return nil
}

// StringSlice is a multi-valued string flag value.
type StringSlice struct {
	values []string
}

// NewStringSlice creates a StringSlice pre-filled with values.
func NewStringSlice(values ...string) *StringSlice {
	return &StringSlice{values: append([]string{}, values...)}
}

func (s *StringSlice) Value() []string {
	if s == nil {
		return nil
	}
	return append([]string{}, s.values...)
}

func (s *StringSlice) set(values []string) {
	s.values = append([]string{}, values...)
}

// StringSliceFlag is a repeatable/comma-separated string flag.
type StringSliceFlag struct {
	Name        string
	Aliases     []string
	Usage       string
	EnvVars     []string
	Value       *StringSlice
	DefaultText string
	Destination *StringSlice
}

func (f *StringSliceFlag) Names() []string   { return namesOf(f.Name, f.Aliases) }
func (f *StringSliceFlag) IsSet() bool       { return false }
func (f *StringSliceFlag) envVars() []string { return f.EnvVars }
func (f *StringSliceFlag) Apply(set map[string]flagValue) error {
	var values []string
	if f.Value != nil {
		values = append(values, f.Value.Value()...)
	}
	if env, ok := envValue(f.EnvVars); ok {
		values = splitSlice(env)
	}
	if existing, ok := set[f.Name]; ok && existing.isSet {
		values = append([]string{}, existing.strSlice...)
	}
	set[f.Name] = flagValue{str: strings.Join(values, ","), strSlice: values, isSet: set[f.Name].isSet}
	if f.Destination != nil {
		f.Destination.set(values)
	}
	return nil
}

func splitSlice(raw string) []string {
	parts := strings.Split(raw, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if trimmed := strings.TrimSpace(p); trimmed != "" {
			out = append(out, trimmed)
		}
	}
	return out
}
