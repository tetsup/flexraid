package orchestration

import (
	"bytes"
	"syscall"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
)

func assertObjectHeaderCache(t *testing.T, layer *Orchestration, objectID shared.ObjectID, wantState stripeCacheState) {
	t.Helper()
	object := layer.objects[objectID]
	if object == nil {
		t.Fatalf("Object %s is not present", objectID)
	}
	current := object.header
	if object.header.Kind == objectKindFile {
		if object.file == nil {
			t.Fatalf("File %s has no Runtime", objectID)
		}
		current = object.file.header
	}
	entry := object.stripe0Entry()
	if entry == nil {
		t.Fatalf("Object %s has no Stripe 0 cache", objectID)
	}
	if entry.state != wantState {
		t.Fatalf("Object %s Stripe 0 state = %v, want %v", objectID, entry.state, wantState)
	}
	encoded, err := current.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	if len(entry.data) < len(encoded) || !bytes.Equal(entry.data[:len(encoded)], encoded) {
		t.Fatalf("Object %s Stripe 0 cache does not contain its current Header", objectID)
	}
}

func TestObjectHeaderMutationsUpdateTheirStripe0CacheFirst(t *testing.T) {
	fixture := newNamespaceFixture(t)
	assertObjectHeaderCache(t, fixture.layer, fixture.rootID, stripeCacheClean)

	created, err := fixture.layer.CreateLocked(CreateRequest{ParentID: fixture.rootID, Name: "file", Mode: 0640})
	if err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, created.ObjectID, stripeCacheClean)
	assertObjectHeaderCache(t, fixture.layer, fixture.rootID, stripeCacheClean)

	opened, err := fixture.layer.OpenLocked(OpenRequest{ObjectID: created.ObjectID, Flags: syscall.O_RDWR})
	if err != nil {
		t.Fatal(err)
	}
	defer fixture.layer.ReleaseLocked(ReleaseRequest{Handle: opened.Handle})
	if _, err := fixture.layer.WriteLocked(WriteRequest{Handle: opened.Handle, ObjectID: created.ObjectID, Data: []byte("x")}); err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, created.ObjectID, stripeCacheDirty)
	mode := uint32(0600)
	if _, err := fixture.layer.SetAttrLocked(SetAttrRequest{ObjectID: created.ObjectID, Handle: opened.Handle, Mode: &mode}); err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, created.ObjectID, stripeCacheDirty)
	if _, err := fixture.layer.FlushLocked(FlushRequest{Handle: opened.Handle}); err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, created.ObjectID, stripeCacheClean)

	linked, err := fixture.layer.LinkLocked(LinkRequest{SourceID: created.ObjectID, ParentID: fixture.rootID, Name: "alias"})
	if err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, linked.ObjectID, stripeCacheClean)
	if fixture.layer.objects[linked.ObjectID].stripe0Entry() == fixture.layer.objects[created.ObjectID].stripe0Entry() {
		t.Fatal("HardLink Header cache aliases the backing File data cache")
	}
	if _, err := fixture.layer.UnlinkLocked(UnlinkRequest{ParentID: fixture.rootID, Name: "file"}); err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, created.ObjectID, stripeCacheClean)
	if _, err := fixture.layer.UnlinkLocked(UnlinkRequest{ParentID: fixture.rootID, Name: "alias"}); err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, linked.ObjectID, stripeCacheClean)
	assertObjectHeaderCache(t, fixture.layer, created.ObjectID, stripeCacheClean)

	directory, err := fixture.layer.MkdirLocked(MkdirRequest{ParentID: fixture.rootID, Name: "directory"})
	if err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, directory.ObjectID, stripeCacheClean)
	atime := time.Now().Add(time.Second)
	if _, err := fixture.layer.SetAttrLocked(SetAttrRequest{ObjectID: directory.ObjectID, Atime: &atime}); err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, directory.ObjectID, stripeCacheClean)

	symlink, err := fixture.layer.SymlinkLocked(SymlinkRequest{ParentID: fixture.rootID, Name: "symbol", Target: "file"})
	if err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, symlink.ObjectID, stripeCacheClean)
	if _, err := fixture.layer.RenameLocked(RenameRequest{SourceParentID: fixture.rootID, SourceName: "symbol", DestinationParentID: fixture.rootID, DestinationName: "renamed-symbol"}); err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, symlink.ObjectID, stripeCacheClean)
	if _, err := fixture.layer.UnlinkLocked(UnlinkRequest{ParentID: fixture.rootID, Name: "renamed-symbol"}); err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, symlink.ObjectID, stripeCacheClean)
	assertObjectHeaderCache(t, fixture.layer, linked.ObjectID, stripeCacheClean)
	if _, err := fixture.layer.RmdirLocked(RmdirRequest{ParentID: fixture.rootID, Name: "directory"}); err != nil {
		t.Fatal(err)
	}
	assertObjectHeaderCache(t, fixture.layer, directory.ObjectID, stripeCacheClean)
	assertObjectHeaderCache(t, fixture.layer, fixture.rootID, stripeCacheClean)
}

func TestInitializeRestoresStripe0HeaderCacheForEveryObjectKind(t *testing.T) {
	fixture := newNamespaceFixture(t)
	file, err := fixture.layer.CreateLocked(CreateRequest{ParentID: fixture.rootID, Name: "file"})
	if err != nil {
		t.Fatal(err)
	}
	link, err := fixture.layer.LinkLocked(LinkRequest{SourceID: file.ObjectID, ParentID: fixture.rootID, Name: "alias"})
	if err != nil {
		t.Fatal(err)
	}
	directory, err := fixture.layer.MkdirLocked(MkdirRequest{ParentID: fixture.rootID, Name: "directory"})
	if err != nil {
		t.Fatal(err)
	}
	symlink, err := fixture.layer.SymlinkLocked(SymlinkRequest{ParentID: fixture.rootID, Name: "symlink", Target: "file"})
	if err != nil {
		t.Fatal(err)
	}

	distributed, err := distribution.New(distribution.NewRequest{IOs: fixture.ios})
	if err != nil {
		t.Fatal(err)
	}
	restored, err := New(NewRequest{Distribution: distributed.Layer})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []shared.ObjectID{fixture.rootID, file.ObjectID, link.ObjectID, directory.ObjectID, symlink.ObjectID} {
		assertObjectHeaderCache(t, restored.Layer, id, stripeCacheClean)
	}
	if restored.Layer.objects[link.ObjectID].stripe0Entry() == restored.Layer.objects[file.ObjectID].stripe0Entry() {
		t.Fatal("restored HardLink Header cache aliases its backing File cache")
	}
}
