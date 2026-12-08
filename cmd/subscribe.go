package cmd

import (
	"errors"
	"fmt"
	"os"
	"os/exec"
	"sort"
	"strings"
	"sync"

	"github.com/urfave/cli/v2"
	"heckel.io/ntfy/v2/client"
	"heckel.io/ntfy/v2/log"
	"heckel.io/ntfy/v2/util"
)

func init() {
	commands = append(commands, cmdSubscribe)
}

// newSubscribeClient builds the client used by subscribe. It is a package variable so tests can
// swap in a client with a short reconnect delay without changing production defaults. The stop
// channel, when non-nil, is closed by tests to terminate the long-lived subscribe loop cleanly;
// in production it is nil and the command runs until the process is signalled.
var newSubscribeClient = func(conf *client.Config, stop <-chan struct{}) *client.Client {
	c := client.New(conf)
	if stop != nil {
		go func() {
			<-stop
			// Closing every active subscription stops its stream and ends doSubscribe's wait
			// group without relying on the process to exit.
			for _, id := range c.ActiveSubscriptionIDs() {
				c.Unsubscribe(id)
			}
		}()
	}
	return c
}

// subscribeStop is nil in production. Tests set and close it to tear down the subscribe loop.
var subscribeStop <-chan struct{}

var flagsSubscribe = append(
	append([]cli.Flag{}, flagsDefault...),
	&cli.StringFlag{Name: "config", Aliases: []string{"c"}, Usage: "client config file"},
	&cli.StringFlag{Name: "state", Usage: "subscription state file (confirmed positions and gaps)", EnvVars: []string{"NTFY_STATE_FILE"}},
	&cli.StringFlag{Name: "since", Aliases: []string{"s"}, Usage: "return events since `SINCE` (Unix timestamp, or all)"},
	&cli.StringFlag{Name: "user", Aliases: []string{"u"}, EnvVars: []string{"NTFY_USER"}, Usage: "username[:password] used to auth against the server"},
	&cli.StringFlag{Name: "token", Aliases: []string{"k"}, EnvVars: []string{"NTFY_TOKEN"}, Usage: "access token used to auth against the server"},
	&cli.BoolFlag{Name: "from-config", Aliases: []string{"from_config", "C"}, Usage: "read subscriptions from config file (service mode)"},
	&cli.BoolFlag{Name: "poll", Aliases: []string{"p"}, Usage: "return events and exit, do not listen for new events"},
	&cli.BoolFlag{Name: "scheduled", Aliases: []string{"sched", "S"}, Usage: "also return scheduled/delayed events"},
)

var cmdSubscribe = &cli.Command{
	Name:      "subscribe",
	Aliases:   []string{"sub"},
	Usage:     "Subscribe to one or more topics on a ntfy server",
	UsageText: "ntfy subscribe [OPTIONS..] [TOPIC]",
	Action:    execSubscribe,
	Category:  categoryClient,
	Flags:     flagsSubscribe,
	Before:    initLogFunc,
	Description: `Subscribe to a topic from a ntfy server, and either print or execute a command for 
every arriving message. There are 3 modes in which the command can be run:

ntfy subscribe TOPIC
  This prints the JSON representation of every incoming message. It is useful when you
  have a command that wants to stream-read incoming JSON messages. Unless --poll is passed,
  this command stays open forever. 

  Examples:
    ntfy subscribe mytopic            # Prints JSON for incoming messages for ntfy.sh/mytopic
    ntfy sub home.lan/backups         # Subscribe to topic on different server
    ntfy sub --poll home.lan/backups  # Just query for latest messages and exit
    ntfy sub -u phil:mypass secret    # Subscribe with username/password
  
ntfy subscribe TOPIC COMMAND
  This executes COMMAND for every incoming messages. The message fields are passed to the
  command as environment variables:

    Variable        Aliases               Description
    --------------- --------------------- -----------------------------------
    $NTFY_ID        $id                   Unique message ID
    $NTFY_TIME      $time                 Unix timestamp of the message delivery
    $NTFY_TOPIC     $topic                Topic name
    $NTFY_MESSAGE   $message, $m          Message body
    $NTFY_TITLE     $title, $t            Message title
    $NTFY_PRIORITY  $priority, $prio, $p  Message priority (1=min, 5=max)
    $NTFY_TAGS      $tags, $tag, $ta      Message tags (comma separated list)
    $NTFY_RAW       $raw                  Raw JSON message

  Examples:
    ntfy sub mytopic 'notify-send "$m"'    # Execute command for incoming messages
    ntfy sub topic1 myscript.sh            # Execute script for incoming messages

ntfy subscribe --from-config
  Service mode (used in ntfy-client.service). This reads the config file and sets up 
  subscriptions for every topic in the "subscribe:" block (see config file).

  Examples: 
    ntfy sub --from-config                           # Read topics from config file
    ntfy sub --config=myclient.yml --from-config     # Read topics from alternate config file

` + clientCommandDescriptionSuffix,
}

func execSubscribe(c *cli.Context) error {
	// Read config and options
	conf, err := loadConfig(c)
	if err != nil {
		return err
	}
	cl := newSubscribeClient(conf, subscribeStop)
	since := c.String("since")
	user := c.String("user")
	token := c.String("token")
	poll := c.Bool("poll")
	scheduled := c.Bool("scheduled")
	fromConfig := c.Bool("from-config")
	topic := c.Args().Get(0)
	command := c.Args().Get(1)

	// Checks
	if user != "" && token != "" {
		return errors.New("cannot set both --user and --token")
	}

	if !fromConfig {
		conf.Subscribe = nil // wipe if --from-config not passed
	}
	var options []client.SubscribeOption
	if since != "" {
		options = append(options, client.WithSince(since))
	}
	if token != "" {
		options = append(options, client.WithBearerAuth(token))
	} else if user != "" {
		var pass string
		parts := strings.SplitN(user, ":", 2)
		if len(parts) == 2 {
			user = parts[0]
			pass = parts[1]
		} else {
			fmt.Fprint(c.App.ErrWriter, "Enter Password: ")
			p, err := util.ReadPassword(c.App.Reader)
			if err != nil {
				return err
			}
			pass = string(p)
			fmt.Fprintf(c.App.ErrWriter, "\r%s\r", strings.Repeat(" ", 20))
		}
		options = append(options, client.WithBasicAuth(user, pass))
	} else if conf.DefaultToken != "" {
		options = append(options, client.WithBearerAuth(conf.DefaultToken))
	} else if conf.DefaultUser != "" && conf.DefaultPassword != nil {
		options = append(options, client.WithBasicAuth(conf.DefaultUser, *conf.DefaultPassword))
	}
	if scheduled {
		options = append(options, client.WithScheduled())
	}
	if topic == "" && len(conf.Subscribe) == 0 {
		return errors.New("must specify topic, type 'ntfy subscribe --help' for help")
	}

	// Execute poll or subscribe
	if poll {
		return doPoll(c, cl, conf, topic, command, options...)
	}
	return doSubscribe(c, cl, conf, topic, command, options...)
}

func doPoll(c *cli.Context, cl *client.Client, conf *client.Config, topic, command string, options ...client.SubscribeOption) error {
	for _, s := range conf.Subscribe { // may be nil
		pollOptions := append(make([]client.SubscribeOption, 0), options...)
		if auth := maybeAddAuthHeader(s, conf); auth != nil {
			pollOptions = append(pollOptions, auth)
		}
		// Filters are applied locally for the same reason as in doSubscribe: a server-side
		// filter charges non-matching messages against the replay budget and can hide older
		// matching messages.
		if err := doPollSingleFiltered(c, cl, s.Topic, s.Command, s.If, pollOptions...); err != nil {
			return err
		}
	}
	if topic != "" {
		if err := doPollSingleFiltered(c, cl, topic, command, nil, options...); err != nil {
			return err
		}
	}
	return nil
}

func doPollSingleFiltered(c *cli.Context, cl *client.Client, topic, command string, filters map[string]string, options ...client.SubscribeOption) error {
	messages, err := cl.Poll(topic, options...)
	if err != nil {
		return err
	}
	for _, m := range messages {
		if !messageMatchesFilters(m, filters) {
			continue
		}
		printMessageOrRunCommand(c, m, command)
	}
	return nil
}

func doSubscribe(c *cli.Context, cl *client.Client, conf *client.Config, topic, command string, options ...client.SubscribeOption) error {
	specs := make([]subscriptionSpec, 0)
	topicOptions := make(map[string][]client.SubscribeOption)
	for _, s := range conf.Subscribe { // May be nil
		// Filters are applied locally instead of being sent to the server. A server-side filter
		// charges filtered-out (non-matching) messages against the replay budget, so a burst of
		// non-matching messages can exhaust the budget and an older matching message is never
		// returned. Local filtering always sees the full replay and cannot lose a match.
		opts := append(make([]client.SubscribeOption, 0), options...)
		if auth := maybeAddAuthHeader(s, conf); auth != nil {
			opts = append(opts, auth)
		}

		command := s.Command
		if command == "" {
			command = conf.DefaultCommand
		}
		specs = append(specs, subscriptionSpec{topic: s.Topic, command: command, filters: s.If})
		topicOptions[s.Topic] = opts
	}
	if topic != "" {
		specs = append(specs, subscriptionSpec{topic: topic, command: command})
		topicOptions[topic] = append(make([]client.SubscribeOption, 0), options...)
	}

	// The state file is the durable "confirmed" position. It survives reconnects and process
	// restarts, unlike the in-memory receive buffer, and is the single source for the resume
	// cursor of each topic.
	stateFile := c.String("state")
	if stateFile == "" {
		stateFile = client.DefaultStateFile
	}
	store, err := client.NewStateStore(stateFile)
	if err != nil {
		return err
	}

	var wg sync.WaitGroup
	for _, spec := range specs {
		opts := topicOptions[spec.topic]
		cursor := store.Cursor(spec.topic)
		if cursor != nil {
			// A persisted cursor overrides --since: "resume from the confirmed position" would be
			// meaningless if an option could silently move the starting point elsewhere.
			opts = stripSinceOptions(opts)
			if gap := store.TopicState(spec.topic); gap != nil && gap.Gap {
				log.Warn("%s Subscription state records a history gap: some messages before ID %s may have been missed",
					spec.topic, cursor.MessageID)
			}
		}
		subscriptionID, err := cl.SubscribeWithCursor(spec.topic, cursor, opts...)
		if err != nil {
			return err
		}
		wg.Add(1)
		go func(spec subscriptionSpec, subscriptionID string) {
			defer wg.Done()
			runSubscription(c, cl, store, spec, subscriptionID)
		}(spec, subscriptionID)
	}
	wg.Wait()
	return nil
}

// subscriptionSpec describes one configured subscription: its topic (also the state key), the
// command to run and the locally applied message filters.
type subscriptionSpec struct {
	topic   string // Topic as given on the CLI / in the config; also the state key
	command string
	filters map[string]string // Applied client-side; see messageMatchesFilters
}

// runSubscription consumes one subscription until its channel is closed (Unsubscribe or process
// exit). The receive loop blocks on a slow consumer instead of dropping messages: every message
// stays either buffered in the per-subscription channel or, after Ack, is backed by the persisted
// cursor, so a slow command can never lose the basis for its confirmation.
func runSubscription(c *cli.Context, cl *client.Client, store *client.StateStore, spec subscriptionSpec, subscriptionID string) {
	msgChan := cl.SubscriptionMessages(subscriptionID)
	errChan := cl.SubscriptionError(subscriptionID)
	gapReported := make(map[string]struct{})
	for {
		select {
		case err, ok := <-errChan:
			if !ok {
				errChan = nil
				continue
			}
			if errors.Is(err, client.ErrMessageHistoryTruncated) {
				log.Warn("%s %s", spec.topic, err.Error())
				if err := store.MarkGap(spec.topic); err != nil {
					log.Warn("%s Cannot persist gap marker: %s", spec.topic, err.Error())
				}
			} else {
				log.Warn("%s %s", spec.topic, err.Error())
			}
		case m, ok := <-msgChan:
			if !ok {
				return
			}
			truncated := m.Truncated
			if m.Truncated {
				if _, seen := gapReported[m.ID]; !seen {
					log.Warn("%s History gap before message %s: at least one message was expired or truncated and was not delivered",
						spec.topic, m.ID)
					gapReported[m.ID] = struct{}{}
				}
				if err := store.MarkGap(spec.topic); err != nil {
					log.Warn("%s Cannot persist gap marker: %s", spec.topic, err.Error())
				}
			}
			if !messageMatchesFilters(m, spec.filters) {
				// Non-matching messages still advance the position: they were delivered and must
				// not be replayed after a restart. Only the command is skipped.
				confirmMessage(cl, store, spec.topic, subscriptionID, m, truncated)
				continue
			}
			log.Debug("%s Dispatching received message: %s", logMessagePrefix(m), m.Raw)
			printMessageOrRunCommand(c, m, spec.command)
			// The command has run (a failed run is logged by runCommand). Confirming only now
			// means the persisted cursor never passes an unhandled message. At-least-once replay
			// plus client-side dedup means a restart after a crash mid-command re-runs at most
			// that one command, never skips one.
			confirmMessage(cl, store, spec.topic, subscriptionID, m, truncated)
		}
	}
}

func confirmMessage(cl *client.Client, store *client.StateStore, topic, subscriptionID string, m *client.Message, truncated bool) {
	cl.Ack(subscriptionID, m.ID, m.Time)
	var err error
	if truncated {
		// Keep the gap marker on the very message that follows the missing history; it is only
		// cleared once a subsequent, complete message is confirmed.
		err = store.Confirm(topic, m.ID, m.Time)
	} else {
		err = store.ConfirmAndClearGap(topic, m.ID, m.Time)
	}
	if err != nil {
		log.Warn("%s Cannot persist confirmed position at %s: %s", topic, m.ID, err.Error())
	}
}

// stripSinceOptions removes caller-provided WithSince options when a persisted cursor takes over.
func stripSinceOptions(options []client.SubscribeOption) []client.SubscribeOption {
	filtered := make([]client.SubscribeOption, 0, len(options))
	for _, option := range options {
		if client.IsSinceOption(option) {
			continue
		}
		filtered = append(filtered, option)
	}
	return filtered
}

// messageMatchesFilters applies the "if:" filters of a config subscription locally. "priority" is
// a comma-separated OR list of priority names/numbers, "tags" a comma-separated AND list, and
// "message"/"title" must match exactly, mirroring the server's query filters.
func messageMatchesFilters(m *client.Message, filters map[string]string) bool {
	for key, value := range filters {
		switch strings.ToLower(key) {
		case "priority", "prio", "p":
			if !priorityMatches(m.Priority, value) {
				return false
			}
		case "tags", "tag", "ta":
			for _, tag := range strings.Split(value, ",") {
				if tag = strings.TrimSpace(tag); tag != "" && !containsString(m.Tags, tag) {
					return false
				}
			}
		case "message", "m":
			if m.Message != value {
				return false
			}
		case "title", "t":
			if m.Title != value {
				return false
			}
		default:
			log.Warn("Ignoring unknown filter %q", key)
		}
	}
	return true
}

func priorityMatches(messagePriority int, filter string) bool {
	for _, part := range strings.Split(filter, ",") {
		part = strings.TrimSpace(part)
		if part == "" {
			continue
		}
		p, err := util.ParsePriority(part)
		if err != nil {
			log.Warn("Invalid priority filter %q: %s", part, err.Error())
			continue
		}
		if p == messagePriority {
			return true
		}
	}
	return false
}

func containsString(list []string, want string) bool {
	for _, v := range list {
		if v == want {
			return true
		}
	}
	return false
}

func maybeAddAuthHeader(s client.Subscribe, conf *client.Config) client.SubscribeOption {
	// if an explicit empty token or empty user:pass is given, exit without auth
	if (s.Token != nil && *s.Token == "") || (s.User != nil && *s.User == "" && s.Password != nil && *s.Password == "") {
		return client.WithEmptyAuth()
	}

	// check for subscription token then subscription user:pass
	if s.Token != nil && *s.Token != "" {
		return client.WithBearerAuth(*s.Token)
	}
	if s.User != nil && *s.User != "" && s.Password != nil {
		return client.WithBasicAuth(*s.User, *s.Password)
	}

	// if no subscription token nor subscription user:pass, check for default token then default user:pass
	if conf.DefaultToken != "" {
		return client.WithBearerAuth(conf.DefaultToken)
	}
	if conf.DefaultUser != "" && conf.DefaultPassword != nil {
		return client.WithBasicAuth(conf.DefaultUser, *conf.DefaultPassword)
	}
	return nil
}

func printMessageOrRunCommand(c *cli.Context, m *client.Message, command string) {
	if command != "" {
		runCommand(c, command, m)
	} else {
		log.Debug("%s Printing raw message", logMessagePrefix(m))
		fmt.Fprintln(c.App.Writer, m.Raw)
	}
}

func runCommand(c *cli.Context, command string, m *client.Message) {
	if err := runCommandInternal(c, command, m); err != nil {
		log.Warn("%s Command failed: %s", logMessagePrefix(m), err.Error())
	}
}

func runCommandInternal(c *cli.Context, script string, m *client.Message) error {
	scriptFile := fmt.Sprintf("%s/ntfy-subscribe-%s.%s", os.TempDir(), util.RandomString(10), scriptExt)
	log.Debug("%s Running command '%s' via temporary script %s", logMessagePrefix(m), script, scriptFile)
	script = scriptHeader + script
	if err := os.WriteFile(scriptFile, []byte(script), 0700); err != nil {
		return err
	}
	defer os.Remove(scriptFile)
	log.Debug("%s Executing script %s", logMessagePrefix(m), scriptFile)
	cmd := exec.Command(scriptLauncher[0], append(scriptLauncher[1:], scriptFile)...)
	cmd.Stdin = c.App.Reader
	cmd.Stdout = c.App.Writer
	cmd.Stderr = c.App.ErrWriter
	cmd.Env = envVars(m)
	return cmd.Run()
}

func envVars(m *client.Message) []string {
	env := make([]string, 0)
	env = append(env, envVar(m.ID, "NTFY_ID", "id")...)
	env = append(env, envVar(m.Topic, "NTFY_TOPIC", "topic")...)
	env = append(env, envVar(fmt.Sprintf("%d", m.Time), "NTFY_TIME", "time")...)
	env = append(env, envVar(m.Message, "NTFY_MESSAGE", "message", "m")...)
	env = append(env, envVar(m.Title, "NTFY_TITLE", "title", "t")...)
	env = append(env, envVar(fmt.Sprintf("%d", m.Priority), "NTFY_PRIORITY", "priority", "prio", "p")...)
	env = append(env, envVar(strings.Join(m.Tags, ","), "NTFY_TAGS", "tags", "tag", "ta")...)
	env = append(env, envVar(m.Raw, "NTFY_RAW", "raw")...)
	sort.Strings(env)
	if log.IsTrace() {
		log.Trace("%s With environment:\n%s", logMessagePrefix(m), strings.Join(env, "\n"))
	}
	return append(os.Environ(), env...)
}

func envVar(value string, vars ...string) []string {
	env := make([]string, 0)
	for _, v := range vars {
		env = append(env, fmt.Sprintf("%s=%s", v, value))
	}
	return env
}

func loadConfig(c *cli.Context) (*client.Config, error) {
	filename := c.String("config")
	if filename != "" {
		return client.LoadConfig(filename)
	}
	if client.DefaultConfigFile != "" {
		if s, _ := os.Stat(client.DefaultConfigFile); s != nil {
			return client.LoadConfig(client.DefaultConfigFile)
		}
		log.Debug("Config file %s not found", client.DefaultConfigFile)
	}
	log.Debug("Loading default config")
	return client.NewConfig(), nil
}

func logMessagePrefix(m *client.Message) string {
	return fmt.Sprintf("%s/%s", util.ShortTopicURL(m.TopicURL), m.ID)
}
