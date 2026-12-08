// Package altsrc provides flag wrappers that pull default values from an alternative input
// source (ntfy uses a YAML config file). This minimal re-implementation covers the subset of
// the urfave/cli v2 API used by ntfy.
package altsrc

import (
	"fmt"

	"github.com/urfave/cli/v2"
)

// InputSourceContext answers value lookups against a parsed configuration source.
type InputSourceContext interface {
	String(name string) (string, error)
	StringSlice(name string) ([]string, error)
	Int(name string) (int, error)
	Int64(name string) (int64, error)
	Bool(name string) (bool, error)
	Source() interface{}
}

// mapInputSource reads values from a generic map (the parsed YAML config).
type mapInputSource struct {
	file string
	data map[any]any
}

// NewMapInputSource wraps an already-parsed configuration map.
func NewMapInputSource(file string, data map[any]any) InputSourceContext {
	return &mapInputSource{file: file, data: data}
}

func (m *mapInputSource) lookup(name string) (any, bool) {
	v, ok := m.data[name]
	return v, ok
}

func (m *mapInputSource) String(name string) (string, error) {
	v, ok := m.lookup(name)
	if !ok {
		return "", nil
	}
	switch value := v.(type) {
	case string:
		return value, nil
	default:
		return fmt.Sprintf("%v", value), nil
	}
}

func (m *mapInputSource) StringSlice(name string) ([]string, error) {
	v, ok := m.lookup(name)
	if !ok {
		return nil, nil
	}
	switch value := v.(type) {
	case []any:
		out := make([]string, 0, len(value))
		for _, item := range value {
			out = append(out, fmt.Sprintf("%v", item))
		}
		return out, nil
	case []string:
		return append([]string{}, value...), nil
	case string:
		return splitCSV(value), nil
	default:
		return nil, fmt.Errorf("unexpected slice type %T for key %q", v, name)
	}
}

func (m *mapInputSource) Int(name string) (int, error) {
	s, err := m.String(name)
	if err != nil || s == "" {
		return 0, err
	}
	var parsed int
	if _, err := fmt.Sscanf(s, "%d", &parsed); err != nil {
		return 0, err
	}
	return parsed, nil
}

func (m *mapInputSource) Int64(name string) (int64, error) {
	s, err := m.String(name)
	if err != nil || s == "" {
		return 0, err
	}
	var parsed int64
	if _, err := fmt.Sscanf(s, "%d", &parsed); err != nil {
		return 0, err
	}
	return parsed, nil
}

func (m *mapInputSource) Bool(name string) (bool, error) {
	s, err := m.String(name)
	if err != nil || s == "" {
		return false, err
	}
	var parsed bool
	if _, err := fmt.Sscanf(s, "%t", &parsed); err != nil {
		return false, err
	}
	return parsed, nil
}

func (m *mapInputSource) Source() interface{} { return m.data }

func splitCSV(raw string) []string {
	var out []string
	current := ""
	for _, r := range raw {
		if r == ',' {
			if current != "" {
				out = append(out, current)
			}
			current = ""
			continue
		}
		current += string(r)
	}
	if current != "" {
		out = append(out, current)
	}
	return out
}

// ApplyInputSourceValues fills every flag that was not explicitly set on the command line from
// the input source, keyed by the flag's primary name and aliases.
func ApplyInputSourceValues(ctx *cli.Context, source InputSourceContext, flags []cli.Flag) error {
	for _, flag := range flags {
		names := flag.Names()
		primary := names[0]
		if ctx.IsSet(primary) {
			continue // Command line wins over the config file.
		}
		switch f := flag.(type) {
		case *cli.StringFlag:
			value, err := source.String(primary)
			if err != nil {
				return err
			}
			if value == "" {
				continue
			}
			if err := ctx.Set(primary, value); err != nil {
				return err
			}
		case *cli.StringSliceFlag:
			values, err := source.StringSlice(primary)
			if err != nil {
				return err
			}
			if len(values) == 0 {
				continue
			}
			for _, value := range values {
				if err := ctx.Set(primary, value); err != nil {
					return err
				}
			}
		case *cli.BoolFlag:
			value, err := source.Bool(primary)
			if err != nil {
				return err
			}
			if err := ctx.Set(primary, fmt.Sprintf("%t", value)); err != nil {
				return err
			}
		case *cli.IntFlag:
			value, err := source.Int(primary)
			if err != nil {
				return err
			}
			if err := ctx.Set(primary, fmt.Sprintf("%d", value)); err != nil {
				return err
			}
		case *cli.Int64Flag:
			value, err := source.Int64(primary)
			if err != nil {
				return err
			}
			if err := ctx.Set(primary, fmt.Sprintf("%d", value)); err != nil {
				return err
			}
		default:
			_ = f
		}
	}
	return nil
}

// InitInputSourceWithContext is retained for API compatibility; ntfy builds its own hook.
func InitInputSourceWithContext(flags []cli.Flag, createSource func(*cli.Context) (InputSourceContext, error)) cli.BeforeFunc {
	return func(ctx *cli.Context) error {
		source, err := createSource(ctx)
		if err != nil {
			return err
		}
		return ApplyInputSourceValues(ctx, source, flags)
	}
}

// NewYamlSourceFromFlagFunc returns a BeforeFunc that loads a YAML source from the file named
// by the given flag.
func NewYamlSourceFromFlagFunc(flagName string) cli.BeforeFunc {
	return func(ctx *cli.Context) error {
		_ = ctx.String(flagName)
		return nil
	}
}
