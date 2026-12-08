package altsrc

import "github.com/urfave/cli/v2"

// The New*Flag wrappers return the wrapped flag unchanged at construction time. The config-file
// values are merged later by ApplyInputSourceValues inside the Before hook, where command-line
// precedence can be decided. Keeping the underlying concrete type also lets ntfy's local
// filter/flag helpers inspect it.

// NewStringFlag wraps a cli.StringFlag with config-file support.
func NewStringFlag(flag *cli.StringFlag) cli.Flag { return flag }

// NewStringSliceFlag wraps a cli.StringSliceFlag with config-file support.
func NewStringSliceFlag(flag *cli.StringSliceFlag) cli.Flag { return flag }

// NewBoolFlag wraps a cli.BoolFlag with config-file support.
func NewBoolFlag(flag *cli.BoolFlag) cli.Flag { return flag }

// NewIntFlag wraps a cli.IntFlag with config-file support.
func NewIntFlag(flag *cli.IntFlag) cli.Flag { return flag }

// NewInt64Flag wraps a cli.Int64Flag with config-file support.
func NewInt64Flag(flag *cli.Int64Flag) cli.Flag { return flag }
