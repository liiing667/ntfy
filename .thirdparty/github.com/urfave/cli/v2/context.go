package cli

import (
	"strconv"
	"time"
)

// Args is the positional argument list of a command invocation.
type Args interface {
	Get(n int) string
	Slice() []string
	Len() int
	Present() bool
	First() string
	Tail() []string
}

type argsImpl struct {
	values []string
}

func (a *argsImpl) Get(n int) string {
	if n < 0 || n >= len(a.values) {
		return ""
	}
	return a.values[n]
}

func (a *argsImpl) Slice() []string { return append([]string{}, a.values...) }
func (a *argsImpl) Len() int        { return len(a.values) }
func (a *argsImpl) Present() bool   { return len(a.values) > 0 }
func (a *argsImpl) First() string   { return a.Get(0) }
func (a *argsImpl) Tail() []string {
	if len(a.values) <= 1 {
		return []string{}
	}
	return append([]string{}, a.values[1:]...)
}

// Context carries parsed flag values and positional arguments into an action or Before hook.
type Context struct {
	App      *App
	Command  *Command
	values   map[string]flagValue
	args     *argsImpl
	lineage  []*Context
}

func newContext(app *App, command *Command, values map[string]flagValue, positional []string) *Context {
	return &Context{
		App:     app,
		Command: command,
		values:  values,
		args:    &argsImpl{values: positional},
	}
}

// String returns the parsed string value of a flag, or "" when unknown.
func (c *Context) String(name string) string {
	if v, ok := c.lookup(name); ok {
		return v.str
	}
	return ""
}

// StringSlice returns the parsed multi-value flag.
func (c *Context) StringSlice(name string) []string {
	if v, ok := c.lookup(name); ok {
		if v.strSlice != nil {
			return append([]string{}, v.strSlice...)
		}
		if v.str != "" {
			return splitSlice(v.str)
		}
	}
	return []string{}
}

// Bool returns the parsed boolean value of a flag.
func (c *Context) Bool(name string) bool {
	v, ok := c.lookup(name)
	if !ok || v.str == "" {
		return false
	}
	parsed, _ := strconv.ParseBool(v.str)
	return parsed
}

// Int returns the parsed integer value of a flag.
func (c *Context) Int(name string) int {
	v, ok := c.lookup(name)
	if !ok || v.str == "" {
		return 0
	}
	parsed, _ := strconv.Atoi(v.str)
	return parsed
}

// Int64 returns the parsed 64-bit integer value of a flag.
func (c *Context) Int64(name string) int64 {
	v, ok := c.lookup(name)
	if !ok || v.str == "" {
		return 0
	}
	parsed, _ := strconv.ParseInt(v.str, 10, 64)
	return parsed
}

// Duration returns the parsed duration value of a flag.
func (c *Context) Duration(name string) time.Duration {
	v, ok := c.lookup(name)
	if !ok || v.str == "" {
		return 0
	}
	parsed, _ := time.ParseDuration(v.str)
	return parsed
}

// IsSet reports whether the flag was explicitly provided on the command line (environment
// variables and input sources do not count as explicitly set, matching urfave/cli semantics).
func (c *Context) IsSet(name string) bool {
	v, ok := c.lookup(name)
	return ok && v.isSet
}

// Set overrides a flag value programmatically; it is also used by the altsrc input source.
func (c *Context) Set(name, value string) error {
	current := c.values[name]
	current.str = value
	current.isSet = true
	c.values[name] = current
	return nil
}

func (c *Context) lookup(name string) (flagValue, bool) {
	for _, ancestor := range c.lineage {
		if v, ok := ancestor.values[name]; ok {
			return v, true
		}
	}
	v, ok := c.values[name]
	return v, ok
}

// Args returns the positional arguments.
func (c *Context) Args() Args { return c.args }

// NArg returns the number of positional arguments.
func (c *Context) NArg() int { return c.args.Len() }

// Lineage returns this context and all of its ancestors, nearest first.
func (c *Context) Lineage() []*Context {
	out := make([]*Context, 0, len(c.lineage)+1)
	out = append(out, c)
	out = append(out, c.lineage...)
	return out
}
