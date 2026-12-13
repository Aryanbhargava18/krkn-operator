/*
Copyright 2025.

Licensed under the Apache License, Version 2.0 (the "License");
you may not use this file except in compliance with the License.
You may obtain a copy of the License at

    http://www.apache.org/licenses/LICENSE-2.0

Unless required by applicable law or agreed to in writing, software
distributed under the License is distributed on an "AS IS" BASIS,
WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
See the License for the specific language governing permissions and
limitations under the License.
*/

// Package terminal provides command validation and whitelisting for kubectl/oc commands
package terminal

import (
	"errors"
	"strings"
)

// Custom error types for better error handling
var (
	// ErrCommandNotFound is returned when command is not kubectl or oc
	ErrCommandNotFound = errors.New("command_not_found")

	// ErrCommandNotPermitted is returned when subcommand or flag is not allowed
	ErrCommandNotPermitted = errors.New("command_not_permitted")
)

// BlockedFlags defines flags that enable streaming or watch modes
// These are blocked in v1 because they require WebSocket/SSE support
// NOTE: This is kept for backward compatibility, use BlockedFlagsSpec for the canonical list
var BlockedFlags = []string{
	"watch",
	"w",
	"follow",
	"f",
	"watch-only",
}

// ValidateCommand validates that a command is safe to execute (read-only)
// Returns an error if the command, subcommand, args, flags, or values are not permitted
func ValidateCommand(cmd *ParsedCommand) error {
	if cmd == nil || !IsCommandAllowed(cmd.Command) {
		return ErrCommandNotFound
	}

	// Empty subcommand is allowed (shows help output)
	if cmd.Subcommand != "" {
		// Validate subcommand is in whitelist for this command
		if !IsSubcommandAllowed(cmd.Command, cmd.Subcommand) {
			return ErrCommandNotPermitted
		}
	}

	for _, arg := range cmd.Args {
		if !isSafePositionalArg(arg) {
			return ErrCommandNotPermitted
		}
	}

	for _, flag := range cmd.BooleanFlags {
		if isExplicitlyBlockedFlag(flag) {
			return ErrCommandNotPermitted
		}
		if _, ok := AllowedBooleanFlags[flag]; !ok {
			return ErrCommandNotPermitted
		}
	}

	for flag, value := range cmd.Flags {
		if isExplicitlyBlockedFlag(flag) {
			return ErrCommandNotPermitted
		}
		_, isValueFlag := AllowedValueFlags[flag]
		_, isBoolFlag := AllowedBooleanFlags[flag]
		if !isValueFlag && !isBoolFlag {
			return ErrCommandNotPermitted
		}
		// Boolean flags must never accept arbitrary values such as "--show-labels=--as=system:admin".
		if isBoolFlag && !isValueFlag {
			if value != "true" && value != "false" {
				return ErrCommandNotPermitted
			}
			continue
		}
		if !isSafeFlagValue(flag, value) {
			return ErrCommandNotPermitted
		}
	}

	return nil
}

func isExplicitlyBlockedFlag(flag string) bool {
	if _, blocked := SecurityBlockedFlags[flag]; blocked {
		return true
	}
	for _, blockedFlag := range BlockedFlags {
		if flag == blockedFlag {
			return true
		}
	}
	return false
}

func isSafePositionalArg(arg string) bool {
	trimmed := strings.TrimSpace(arg)
	if trimmed == "" || strings.HasPrefix(trimmed, "-") {
		return false
	}
	return !strings.ContainsAny(arg, "\x00\r\n")
}

func isSafeFlagValue(flag, value string) bool {
	if strings.ContainsAny(value, "\x00\r\n") {
		return false
	}
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return false
	}
	if strings.HasPrefix(trimmed, "-") {
		// kubectl logs allows negative line counts such as --tail=-1.
		if flag == "tail" && isNegativeInteger(trimmed) {
			return true
		}
		return false
	}
	return true
}

func isNegativeInteger(s string) bool {
	if len(s) < 2 || s[0] != '-' {
		return false
	}
	for i := 1; i < len(s); i++ {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// IsStreamingFlag checks if a flag name indicates streaming behavior
func IsStreamingFlag(flagName string) bool {
	// Remove all leading dashes and convert to lowercase
	normalized := strings.ToLower(strings.TrimLeft(flagName, "-"))
	for _, blocked := range BlockedFlags {
		if normalized == blocked {
			return true
		}
	}
	return false
}
