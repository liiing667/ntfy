package cli

import (
	"fmt"
	"io"
	"os"
	"strings"
)

// BeforeFunc is a hook executed before a command action.
type BeforeFunc func(*Context) error

// ActionFunc is the signature of a command action.
type ActionFunc func(*Context) error

// AppHelpTemplate is appended to by callers (see main.go); it is printed on --help.
var AppHelpTemplate = `NAME:
   {{.Name}} - {{.Usage}}

USAGE:
   {{.UsageText}}
`

// App is the top-level command-line application.
type App struct {
	Name                   string
	Usage                  string
	UsageText              string
	Description            string
	Version                string
	HideVersion            bool
	HideHelp               bool
	UseShortOptionHandling bool
	EnableBashCompletion   bool
	Reader                 io.Reader
	Writer                 io.Writer
	ErrWriter              io.Writer
	Commands               []*Command
	Flags                  []Flag
	Action                 ActionFunc
	Before                 BeforeFunc
	After                  BeforeFunc
	Metadata               map[string]any
	CustomHelpTemplates    map[string]string
}

// Command is one (possibly nested) subcommand of an App.
type Command struct {
	Name            string
	Aliases         []string
	Usage           string
	UsageText       string
	Description     string
	Category        string
	Action          ActionFunc
	Before          BeforeFunc
	After           BeforeFunc
	Flags           []Flag
	Subcommands     []*Command
	HideHelp        bool
	CustomHelpTemplates map[string]string
}

// Names returns the command name and aliases.
func (c *Command) Names() []string { return namesOf(c.Name, c.Aliases) }

// Run parses args (args[0] is conventionally the executable name), resolves the target
// command, applies every flag (command line overrides environment overrides struct defaults)
// and runs the Before hooks and the action.
func (a *App) Run(args []string) error {
	if len(args) == 0 {
		args = []string{a.Name}
	}
	tokens := args[1:]
	if len(tokens) > 0 && (tokens[0] == "-h" || tokens[0] == "--help") {
		a.printHelp()
		return nil
	}
	if len(tokens) > 0 && !a.HideVersion && (tokens[0] == "-v" || tokens[0] == "--version") {
		fmt.Fprintln(a.out(), a.Version)
		return nil
	}

	command, remaining := a.resolveCommand(tokens)
	flags := append(copyFlags(a.Flags), command.Flags...)
	parsed, positional, err := parseTokens(remaining, flags, a.UseShortOptionHandling)
	if err != nil {
		return err
	}
	if err := applyFlags(flags, parsed); err != nil {
		return err
	}
	ctx := newContext(a, command, parsed, positional)

	hooks := make([]BeforeFunc, 0, 2)
	if a.Before != nil {
		hooks = append(hooks, a.Before)
	}
	if command.Before != nil {
		hooks = append(hooks, command.Before)
	}
	for _, hook := range hooks {
		if err := hook(ctx); err != nil {
			return err
		}
	}
	if command.Action == nil && a.Action == nil {
		a.printHelp()
		return nil
	}
	action := command.Action
	if action == nil {
		action = a.Action
	}
	if err := action(ctx); err != nil {
		return err
	}
	if command.After != nil {
		return command.After(ctx)
	}
	if a.After != nil {
		return a.After(ctx)
	}
	return nil
}

func (a *App) out() io.Writer {
	if a.Writer != nil {
		return a.Writer
	}
	return os.Stdout
}

func (a *App) printHelp() {
	template := AppHelpTemplate
	rendered := strings.NewReplacer(
		"{{.Name}}", a.Name,
		"{{.Usage}}", a.Usage,
		"{{.UsageText}}", a.UsageText,
	).Replace(template)
	fmt.Fprint(a.out(), rendered)
}

func copyFlags(flags []Flag) []Flag {
	out := make([]Flag, len(flags))
	copy(out, flags)
	return out
}

// resolveCommand walks the positional tokens and nested subcommands, returning the deepest
// matching command plus the tokens that remain to be parsed as flags/arguments.
func (a *App) resolveCommand(tokens []string) (*Command, []string) {
	current := &Command{Name: a.Name, Flags: a.Flags, Action: nil}
	commands := a.Commands
	i := 0
	for i < len(tokens) {
		token := tokens[i]
		if strings.HasPrefix(token, "-") {
			break
		}
		next := findCommand(commands, token)
		if next == nil {
			break
		}
		current = next
		commands = next.Subcommands
		i++
	}
	return current, tokens[i:]
}

func findCommand(commands []*Command, name string) *Command {
	for _, command := range commands {
		for _, candidate := range command.Names() {
			if candidate == name {
				return command
			}
		}
	}
	return nil
}

func applyFlags(flags []Flag, set map[string]flagValue) error {
	for _, flag := range flags {
		if err := flag.Apply(set); err != nil {
			return err
		}
	}
	return nil
}
