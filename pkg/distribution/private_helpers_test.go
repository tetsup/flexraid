package distribution

import (
	"bytes"
	"testing"

	"github.com/tetsup/flexraid/pkg/storage"
)

func TestCloneChunks(t *testing.T) {
	source := map[chunkNo]chunkLocation{
		0:          {ioIndex: 2, key: storage.FileKey{StripeVersion: 7}, data: []byte("alpha")},
		parityFlag: {ioIndex: 3, key: storage.FileKey{StripeVersion: 8}, data: []byte("parity")},
	}
	got := cloneChunks(source)
	if len(got) != len(source) {
		t.Fatalf("got %d entries, want %d", len(got), len(source))
	}
	for no, want := range source {
		actual, ok := got[no]
		if !ok {
			t.Fatalf("missing chunk %v", no)
		}
		if actual.ioIndex != want.ioIndex || actual.key != want.key || !bytes.Equal(actual.data, want.data) {
			t.Fatalf("chunk %v got %#v, want %#v", no, actual, want)
		}
	}
	got[0].data[0] = 'X'
	if !bytes.Equal(source[0].data, []byte("alpha")) {
		t.Fatalf("cloned payload aliases source: %q", source[0].data)
	}
	got[0] = chunkLocation{}
	if source[0].ioIndex != 2 {
		t.Fatalf("replacing clone entry changed source: %#v", source[0])
	}
}

func TestExpectedChunkNos(t *testing.T) {
	tests := []struct {
		name   string
		method distributionMethod
		want   []chunkNo
	}{
		{
			name:   "mirror data chunks",
			method: distributionMethod{distributionType: distributionMirror, numChunks: 3},
			want:   []chunkNo{0, 1, 2},
		},
		{
			name:   "parity data and parity chunk",
			method: distributionMethod{distributionType: distributionParity, numChunks: 2, numParities: 1},
			want:   []chunkNo{0, 1, parityFlag},
		},
		{
			name:   "multiple parity indexes",
			method: distributionMethod{distributionType: distributionParity, numChunks: 1, numParities: 2},
			want:   []chunkNo{0, parityFlag, parityFlag | 1},
		},
		{
			name:   "empty method",
			method: distributionMethod{},
			want:   []chunkNo{},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := expectedChunkNos(tt.method)
			if len(got) != len(tt.want) {
				t.Fatalf("got %v, want %v", got, tt.want)
			}
			for i := range tt.want {
				if got[i] != tt.want[i] {
					t.Fatalf("got %v, want %v", got, tt.want)
				}
			}
		})
	}
}
