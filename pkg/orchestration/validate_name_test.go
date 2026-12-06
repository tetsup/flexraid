package orchestration

import (
	"errors"
	"strings"
	"testing"
)

func TestValidateName(t *testing.T) {
	tests := []struct {
		name    string
		value   string
		isRoot  bool
		wantErr error
	}{
		{name: "ascii", value: "notes.txt"},
		{name: "multibyte at 255 bytes", value: strings.Repeat("あ", 85)},
		{name: "root empty", value: "", isRoot: true},
		{name: "empty", value: "", wantErr: errInvalidName},
		{name: "dot", value: ".", wantErr: errInvalidName},
		{name: "dot dot", value: "..", wantErr: errInvalidName},
		{name: "slash", value: "a/b", wantErr: errInvalidName},
		{name: "NUL", value: "bad\x00name", wantErr: errInvalidName},
		{name: "invalid UTF-8", value: string([]byte{0xff}), wantErr: errInvalidName},
		{name: "256 bytes", value: strings.Repeat("a", 256), wantErr: errNameTooLong},
		{name: "root must be empty", value: "root", isRoot: true, wantErr: errInvalidName},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			err := validateName(test.value, test.isRoot)
			if !errors.Is(err, test.wantErr) {
				t.Fatalf("validateName(%q, %t) = %v, want %v", test.value, test.isRoot, err, test.wantErr)
			}
		})
	}
}
