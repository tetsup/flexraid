package orchestration

import (
	"fmt"
	"strings"
	"unicode/utf8"

	"github.com/tetsup/flexraid/pkg/shared/config"
)

// validateName enforces the persisted Namespace Name contract. The root
// Directory is the sole exception and must have an empty Name.
func validateName(name string, isRoot bool) error {
	if isRoot {
		if name == "" {
			return nil
		}
		return fmt.Errorf("%w: root Name must be empty", errInvalidName)
	}
	if uint64(len(name)) > uint64(config.MaxNameLength) {
		return errNameTooLong
	}
	if name == "" || name == "." || name == ".." ||
		!utf8.ValidString(name) || strings.ContainsAny(name, "/\x00") {
		return fmt.Errorf("%w: %q", errInvalidName, name)
	}
	return nil
}
