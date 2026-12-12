package orchestration

import (
	"bytes"
	"context"
	"errors"
	"os"
	"sync"
	"syscall"
	"testing"

	"github.com/tetsup/flexraid/pkg/distribution"
	"github.com/tetsup/flexraid/pkg/shared"
)

func TestLinkKeepsFileKindAndSharesData(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.CreateLocked(CreateRequest{ParentID: fixture.rootID, Name: "original", Mode: 0640})
	if err != nil {
		t.Fatal(err)
	}
	opened, err := fixture.layer.OpenLocked(OpenRequest{ObjectID: created.ObjectID, Flags: syscall.O_RDWR})
	if err != nil {
		t.Fatal(err)
	}
	content := []byte("shared file contents")
	if _, err := fixture.layer.WriteLocked(WriteRequest{Handle: opened.Handle, ObjectID: created.ObjectID, Data: content}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.FlushLocked(FlushRequest{Handle: opened.Handle}); err != nil {
		t.Fatal(err)
	}

	linked, err := fixture.layer.LinkLocked(LinkRequest{SourceID: created.ObjectID, ParentID: fixture.rootID, Name: "alias"})
	if err != nil {
		t.Fatal(err)
	}
	if linked.ObjectID == created.ObjectID {
		t.Fatal("new HardLink reused the backing ObjectID")
	}
	original, err := fixture.layer.LookupLocked(LookupRequest{ParentID: fixture.rootID, Name: "original"})
	if err != nil || original.ObjectID != created.ObjectID || original.Kind != objectKindFile {
		t.Fatalf("original lookup = %+v, %v", original, err)
	}
	alias, err := fixture.layer.LookupLocked(LookupRequest{ParentID: fixture.rootID, Name: "alias"})
	if err != nil || alias.ObjectID != linked.ObjectID || alias.Kind != objectKindHardLink {
		t.Fatalf("alias lookup = %+v, %v", alias, err)
	}
	if got := fixture.layer.objects[created.ObjectID].header.ParentID; got == nil || *got != fixture.rootID {
		t.Fatalf("File ParentID = %v, want root %s", got, fixture.rootID)
	}
	for _, id := range []string{created.ObjectID.String(), linked.ObjectID.String()} {
		parsed := testID(id)
		attr, err := fixture.layer.GetAttrLocked(GetAttrRequest{ObjectID: parsed})
		if err != nil || attr.Attributes.Nlink != 2 {
			t.Fatalf("GetAttr(%s) = %+v, %v; want NLink 2", id, attr, err)
		}
	}

	aliasHandle, err := fixture.layer.OpenLocked(OpenRequest{ObjectID: linked.ObjectID, Flags: syscall.O_RDONLY})
	if err != nil {
		t.Fatal(err)
	}
	read, err := fixture.layer.ReadLocked(ReadRequest{Handle: aliasHandle.Handle, ObjectID: linked.ObjectID, Size: uint32(len(content))})
	if err != nil || !bytes.Equal(read.Data, content) {
		t.Fatalf("read through alias = %q, %v", read.Data, err)
	}
	if _, err := fixture.layer.ReleaseLocked(ReleaseRequest{Handle: aliasHandle.Handle}); err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.ReleaseLocked(ReleaseRequest{Handle: opened.Handle}); err != nil {
		t.Fatal(err)
	}

	restartedDistribution, err := distribution.New(distribution.NewRequest{IOs: fixture.ios})
	if err != nil {
		t.Fatal(err)
	}
	restarted, err := New(NewRequest{Distribution: restartedDistribution.Layer})
	if err != nil {
		t.Fatal(err)
	}
	restoredOriginal, err := restarted.Layer.LookupLocked(LookupRequest{ParentID: fixture.rootID, Name: "original"})
	if err != nil || restoredOriginal.Kind != objectKindFile {
		t.Fatalf("restored original = %+v, %v", restoredOriginal, err)
	}
	restoredAlias, err := restarted.Layer.LookupLocked(LookupRequest{ParentID: fixture.rootID, Name: "alias"})
	if err != nil || restoredAlias.Kind != objectKindHardLink {
		t.Fatalf("restored alias = %+v, %v", restoredAlias, err)
	}
	assertObjectHeaderCache(t, restarted.Layer, created.ObjectID, stripeCacheClean)
	assertObjectHeaderCache(t, restarted.Layer, linked.ObjectID, stripeCacheClean)
	handle, err := restarted.Layer.OpenLocked(OpenRequest{ObjectID: restoredAlias.ObjectID, Flags: syscall.O_RDONLY})
	if err != nil {
		t.Fatal(err)
	}
	defer restarted.Layer.ReleaseLocked(ReleaseRequest{Handle: handle.Handle})
	read, err = restarted.Layer.ReadLocked(ReadRequest{Handle: handle.Handle, ObjectID: restoredAlias.ObjectID, Size: uint32(len(content))})
	if err != nil || !bytes.Equal(read.Data, content) {
		t.Fatalf("read after restart = %q, %v", read.Data, err)
	}
}

func TestLinkFromHardLinkAddsAnotherDirectReference(t *testing.T) {
	fixture := newNamespaceFixture(t)
	file, err := fixture.layer.CreateLocked(CreateRequest{ParentID: fixture.rootID, Name: "a"})
	if err != nil {
		t.Fatal(err)
	}
	first, err := fixture.layer.LinkLocked(LinkRequest{SourceID: file.ObjectID, ParentID: fixture.rootID, Name: "b"})
	if err != nil {
		t.Fatal(err)
	}
	second, err := fixture.layer.LinkLocked(LinkRequest{SourceID: first.ObjectID, ParentID: fixture.rootID, Name: "c"})
	if err != nil {
		t.Fatal(err)
	}
	if got := fixture.layer.objects[second.ObjectID].header.TargetID; got == nil || *got != file.ObjectID {
		t.Fatalf("second HardLink target = %v, want backing %s", got, file.ObjectID)
	}
	for _, name := range []string{"a", "b", "c"} {
		entry, err := fixture.layer.LookupLocked(LookupRequest{ParentID: fixture.rootID, Name: name})
		if err != nil {
			t.Fatalf("Lookup(%q): %v", name, err)
		}
		attr, err := fixture.layer.GetAttrLocked(GetAttrRequest{ObjectID: entry.ObjectID})
		if err != nil || attr.Attributes.Nlink != 3 {
			t.Fatalf("GetAttr(%q) = %+v, %v; want NLink 3", name, attr, err)
		}
	}
}

func TestLinkRejectsInvalidRequestsWithoutAddingName(t *testing.T) {
	fixture := newNamespaceFixture(t)
	file, err := fixture.layer.CreateLocked(CreateRequest{ParentID: fixture.rootID, Name: "file"})
	if err != nil {
		t.Fatal(err)
	}
	_, err = fixture.layer.LinkLocked(LinkRequest{SourceID: file.ObjectID, ParentID: fixture.rootID, Name: "alias"})
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", ".", "..", "bad/name", "bad\x00name"} {
		if _, err := fixture.layer.LinkLocked(LinkRequest{SourceID: file.ObjectID, ParentID: fixture.rootID, Name: name}); err == nil {
			t.Errorf("Link accepted invalid name %q", name)
		}
	}
	if _, err := fixture.layer.LinkLocked(LinkRequest{SourceID: file.ObjectID, ParentID: fixture.rootID, Name: "alias"}); !errors.Is(err, os.ErrExist) {
		t.Fatalf("duplicate Link = %v, want os.ErrExist", err)
	}
	if _, err := fixture.layer.LinkLocked(LinkRequest{SourceID: fixture.rootID, ParentID: fixture.rootID, Name: "directory"}); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("Link directory = %v, want EPERM", err)
	}
	missing := testID("22345678-9abc-4def-8abc-1234567890ab")
	if _, err := fixture.layer.LinkLocked(LinkRequest{SourceID: file.ObjectID, ParentID: missing, Name: "missing-parent"}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("Link under missing parent = %v, want os.ErrNotExist", err)
	}
	symlink, err := fixture.layer.SymlinkLocked(SymlinkRequest{ParentID: fixture.rootID, Name: "sym", Target: "target"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.LinkLocked(LinkRequest{SourceID: symlink.ObjectID, ParentID: fixture.rootID, Name: "sym-link"}); !errors.Is(err, syscall.EPERM) {
		t.Fatalf("Link symlink = %v, want EPERM", err)
	}
	if _, err := fixture.layer.LookupLocked(LookupRequest{ParentID: fixture.rootID, Name: "missing-parent"}); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("failed Link published a name: %v", err)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := fixture.layer.LinkLocked(LinkRequest{Context: ctx, SourceID: file.ObjectID, ParentID: fixture.rootID, Name: "cancelled"}); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled Link = %v, want context.Canceled", err)
	}
}

func TestGetAttrHidesHardLinkAndReturnsBackingIdentity(t *testing.T) {
	fixture := newNamespaceFixture(t)
	file, err := fixture.layer.CreateLocked(CreateRequest{ParentID: fixture.rootID, Name: "original", Mode: 0640})
	if err != nil {
		t.Fatal(err)
	}
	link, err := fixture.layer.LinkLocked(LinkRequest{SourceID: file.ObjectID, ParentID: fixture.rootID, Name: "alias"})
	if err != nil {
		t.Fatal(err)
	}
	for _, id := range []shared.ObjectID{file.ObjectID, link.ObjectID} {
		got, err := fixture.layer.GetAttrLocked(GetAttrRequest{ObjectID: id})
		if err != nil {
			t.Fatalf("GetAttr(%s): %v", id, err)
		}
		if got.Attributes.ObjectID != file.ObjectID || got.Attributes.Kind != objectKindFile {
			t.Fatalf("GetAttr(%s) identity/kind = %s/%v, want backing %s/File", id, got.Attributes.ObjectID, got.Attributes.Kind, file.ObjectID)
		}
		if got.Attributes.Nlink != 2 || got.Attributes.Mode != 0640 {
			t.Fatalf("GetAttr(%s) attrs = %+v, want nlink 2 and mode 0640", id, got.Attributes)
		}
	}
}

// [HardLinkCount]
func TestHardLinkCountTracksLinkAndUnlink(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.CreateLocked(CreateRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "counted", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	file := fixture.layer.getObject(created.ObjectID)
	if file.file.linkCount != 1 {
		t.Fatalf("initial link count = %d, want 1", file.file.linkCount)
	}

	_, err = fixture.layer.LinkLocked(LinkRequest{Context: context.Background(), SourceID: created.ObjectID, ParentID: fixture.rootID, Name: "alias"})
	if err != nil {
		t.Fatal(err)
	}
	if file.file.linkCount != 2 {
		t.Fatalf("after Link count = %d, want 2", file.file.linkCount)
	}
	if _, err := fixture.layer.RenameLocked(RenameRequest{Context: context.Background(), SourceParentID: fixture.rootID, SourceName: "alias", DestinationParentID: fixture.rootID, DestinationName: "renamed-alias"}); err != nil {
		t.Fatal(err)
	}
	if file.file.linkCount != 2 {
		t.Fatalf("after Rename count = %d, want 2", file.file.linkCount)
	}
	renamed, err := fixture.layer.LookupLocked(LookupRequest{ParentID: fixture.rootID, Name: "renamed-alias"})
	if err != nil {
		t.Fatal(err)
	}
	attr, err := fixture.layer.GetAttrLocked(GetAttrRequest{ObjectID: renamed.ObjectID})
	if err != nil {
		t.Fatal(err)
	}
	if attr.Attributes.Nlink != 2 {
		t.Fatalf("HardLink Nlink = %d, want 2", attr.Attributes.Nlink)
	}

	if _, err := fixture.layer.UnlinkLocked(UnlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "counted"}); err != nil {
		t.Fatal(err)
	}
	if file.file.linkCount != 1 {
		t.Fatalf("after Unlink direct name count = %d, want 1", file.file.linkCount)
	}
	attr, err = fixture.layer.GetAttrLocked(GetAttrRequest{ObjectID: renamed.ObjectID})
	if err != nil {
		t.Fatal(err)
	}
	if attr.Attributes.Nlink != 1 {
		t.Fatalf("remaining HardLink Nlink = %d, want 1", attr.Attributes.Nlink)
	}
	if _, err := fixture.layer.UnlinkLocked(UnlinkRequest{Context: context.Background(), ParentID: fixture.rootID, Name: "renamed-alias"}); err != nil {
		t.Fatal(err)
	}
	if file.file.linkCount != 0 {
		t.Fatalf("after final Unlink count = %d, want 0", file.file.linkCount)
	}
}

// [ObjectLockGroup] [HardLinkCount]
func TestConcurrentLinkAndUnlinkPreserveBackingFileLifecycle(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.CreateLocked(CreateRequest{ParentID: fixture.rootID, Name: "source", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	start := make(chan struct{})
	var wait sync.WaitGroup
	var linkResult LinkResponse
	var linkErr, unlinkErr error
	wait.Add(2)
	go func() {
		defer wait.Done()
		<-start
		linkResult, linkErr = fixture.layer.LinkLocked(LinkRequest{SourceID: created.ObjectID, ParentID: fixture.rootID, Name: "alias"})
	}()
	go func() {
		defer wait.Done()
		<-start
		_, unlinkErr = fixture.layer.UnlinkLocked(UnlinkRequest{ParentID: fixture.rootID, Name: "source"})
	}()
	close(start)
	wait.Wait()
	if unlinkErr != nil {
		t.Fatalf("Unlink(source): %v", unlinkErr)
	}
	if linkErr != nil && !errors.Is(linkErr, os.ErrNotExist) {
		t.Fatalf("Link(alias): %v", linkErr)
	}
	if linkErr == nil {
		alias, lookupErr := fixture.layer.LookupLocked(LookupRequest{ParentID: fixture.rootID, Name: "alias"})
		if lookupErr != nil || alias.ObjectID != linkResult.ObjectID {
			t.Fatalf("Lookup(alias) = %+v, %v", alias, lookupErr)
		}
		attributes, attrErr := fixture.layer.GetAttrLocked(GetAttrRequest{ObjectID: alias.ObjectID})
		if attrErr != nil || attributes.Attributes.Nlink != 1 {
			t.Fatalf("GetAttr(alias) = %+v, %v; want NLink 1", attributes, attrErr)
		}
		if fixture.layer.getObject(created.ObjectID).file.linkCount != 1 {
			t.Fatal("backing File link count does not match the surviving alias")
		}
	} else {
		if _, lookupErr := fixture.layer.LookupLocked(LookupRequest{ParentID: fixture.rootID, Name: "alias"}); !errors.Is(lookupErr, os.ErrNotExist) {
			t.Fatalf("alias exists after Link rejected: %v", lookupErr)
		}
	}
}
