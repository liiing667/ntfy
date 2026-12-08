package cli

import (
	"fmt"
	"strings"
)

// parseToken splits a token list into flag values (keyed by the primary flag name, with alias
// resolution) and positional arguments. Supported shapes mirror urfave/cli:
//
//	--flag=value, --flag value, --bool, -fvalue, -f=value, -f value, -abc (short booleans).
//
// Everything after "--" is positional.
func parseTokens(tokens []string, flags []Flag, shortOptionHandling bool) (map[string]flagValue, []string, error) {
	byLong := make(map[string]Flag)
	byShort := make(map[string]Flag)
	for _, flag := range flags {
		names := flag.Names()
		byLong[names[0]] = flag
		for _, alias := range names[1:] {
			byLong[alias] = flag
			if len(alias) == 1 {
				byShort[alias] = flag
			}
		}
		if len(names[0]) == 1 {
			byShort[names[0]] = flag
		}
	}

	set := make(map[string]flagValue)
	positional := make([]string, 0)
	for i := 0; i < len(tokens); i++ {
		token := tokens[i]
		if token == "--" {
			positional = append(positional, tokens[i+1:]...)
			break
		}
		if strings.HasPrefix(token, "--") {
			name, value, hasValue := splitToken(token[2:])
			flag, ok := byLong[name]
			if !ok {
				return nil, nil, fmt.Errorf("flag provided but not defined: -%s", name)
			}
			primary := flag.Names()[0]
			if !hasValue {
				if _, isBool := flag.(*BoolFlag); isBool {
					set[primary] = flagValue{str: "true", isSet: true}
					continue
				}
				if i+1 >= len(tokens) {
					return nil, nil, fmt.Errorf("flag needs an argument: --%s", name)
				}
				i++
				value = tokens[i]
			}
			if err := storeValue(set, flag, value); err != nil {
				return nil, nil, err
			}
			continue
		}
		if strings.HasPrefix(token, "-") && token != "-" {
			body := token[1:]
			// -f=value or -fvalue forms; otherwise the next token may be the value.
			idx := 0
			for idx < len(body) {
				short := string(body[idx])
				flag, ok := byShort[short]
				if !ok {
					return nil, nil, fmt.Errorf("flag provided but not defined: -%s", short)
				}
				primary := flag.Names()[0]
				if _, isBool := flag.(*BoolFlag); isBool {
					set[primary] = flagValue{str: "true", isSet: true}
					idx++
					continue
				}
				rest := body[idx+1:]
				rest = strings.TrimPrefix(rest, "=")
				if rest == "" {
					if i+1 >= len(tokens) {
						return nil, nil, fmt.Errorf("flag needs an argument: -%s", short)
					}
					i++
					rest = tokens[i]
				}
				if err := storeValue(set, flag, rest); err != nil {
					return nil, nil, err
				}
				break
			}
			continue
		}
		positional = append(positional, token)
	}
	return set, positional, nil
}

func splitToken(raw string) (name, value string, hasValue bool) {
	if idx := strings.IndexByte(raw, '='); idx >= 0 {
		return raw[:idx], raw[idx+1:], true
	}
	return raw, "", false
}

func storeValue(set map[string]flagValue, flag Flag, value string) error {
	primary := flag.Names()[0]
	existing := set[primary]
	existing.isSet = true
	if _, isSlice := flag.(*StringSliceFlag); isSlice {
		existing.strSlice = append(existing.strSlice, splitSlice(value)...)
		existing.str = strings.Join(existing.strSlice, ",")
	} else {
		// Scalar flags keep the last value supplied on the command line.
		existing.str = value
		existing.strSlice = nil
	}
	set[primary] = existing
	return nil
}
