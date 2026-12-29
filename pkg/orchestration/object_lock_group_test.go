package orchestration

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/tetsup/flexraid/pkg/shared"
)

func testObjectID(last byte) shared.ObjectID {
	var id shared.ObjectID
	id[6] = 0x40
	id[8] = 0x80
	id[15] = last
	return id
}

func TestObjectLockGroupOrdersAndMergesClaims(t *testing.T) {
	first, second := testObjectID(1), testObjectID(2)
	layer := &Orchestration{objects: map[shared.ObjectID]*runtimeObject{
		first:  {},
		second: {},
	}}
	group := newObjectLockGroup(layer)
	if err := group.Add(second, objectLockShared); err != nil {
		t.Fatal(err)
	}
	if err := group.Add(first, objectLockShared); err != nil {
		t.Fatal(err)
	}
	if err := group.Add(second, objectLockExclusive); err != nil {
		t.Fatal(err)
	}
	if err := group.Lock(); err != nil {
		t.Fatal(err)
	}
	defer group.Unlock()
	if len(group.locked) != 2 {
		t.Fatalf("locked %d Objects, want 2", len(group.locked))
	}
	if group.locked[0].id != first || group.locked[1].id != second {
		t.Fatalf("lock order = %v, %v; want ascending ObjectID", group.locked[0].id, group.locked[1].id)
	}
	if group.locked[1].mode != objectLockExclusive {
		t.Fatal("exclusive claim was not retained")
	}
}

func TestObjectLockGroupRejectsAddWhileLockedAndAllowsAddAfterUnlock(t *testing.T) {
	first, second := testObjectID(1), testObjectID(2)
	layer := &Orchestration{objects: map[shared.ObjectID]*runtimeObject{first: {}, second: {}}}
	group := newObjectLockGroup(layer)
	if err := group.Add(first, objectLockShared); err != nil {
		t.Fatal(err)
	}
	if err := group.Lock(); err != nil {
		t.Fatal(err)
	}
	if err := group.Add(second, objectLockExclusive); err == nil {
		t.Fatal("Add while locked unexpectedly succeeded")
	}
	group.Unlock()
	if err := group.Add(second, objectLockExclusive); err != nil {
		t.Fatalf("Add after Unlock: %v", err)
	}
	if err := group.Lock(); err != nil {
		t.Fatalf("Lock after extending unlocked group: %v", err)
	}
	defer group.Unlock()
	if len(group.locked) != 2 {
		t.Fatalf("locked %d Objects after Add, want 2", len(group.locked))
	}
}

func TestObjectLockGroupUnlocksInReverseOrderAndCanRelock(t *testing.T) {
	id := testObjectID(1)
	layer := &Orchestration{objects: map[shared.ObjectID]*runtimeObject{id: {}}}
	group := newObjectLockGroup(layer)
	if err := group.Add(id, objectLockExclusive); err != nil {
		t.Fatal(err)
	}
	if err := group.Lock(); err != nil {
		t.Fatal(err)
	}
	group.Unlock()
	if err := group.Lock(); err != nil {
		t.Fatalf("relock: %v", err)
	}
	group.Unlock()
}

// [ObjectLockGroup]
func TestObjectLockGroupAllowsIndependentObjectsToProceed(t *testing.T) {
	first, second := testObjectID(1), testObjectID(2)
	layer := &Orchestration{objects: map[shared.ObjectID]*runtimeObject{first: {}, second: {}}}
	firstGroup, err := layer.lockObjects(objectLockMemberRequest{id: first, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	defer firstGroup.Unlock()
	secondGroup, err := layer.lockObjects(objectLockMemberRequest{id: second, mode: objectLockExclusive})
	if err != nil {
		t.Fatalf("independent Object was blocked: %v", err)
	}
	secondGroup.Unlock()
}

// [OrchestrationMapSynchronization]
func TestObjectLockGroupDoesNotHoldObjectMapLockWhileWaiting(t *testing.T) {
	first, second := testObjectID(1), testObjectID(2)
	firstObject := &runtimeObject{}
	layer := &Orchestration{objects: map[shared.ObjectID]*runtimeObject{first: firstObject}}
	firstObject.mu.Lock()
	started := make(chan struct{})
	locked := make(chan *objectLockGroup, 1)
	go func() {
		close(started)
		group, err := layer.lockObjects(objectLockMemberRequest{id: first, mode: objectLockExclusive})
		if err != nil {
			locked <- nil
			return
		}
		locked <- group
	}()
	<-started
	select {
	case <-time.After(20 * time.Millisecond):
	case group := <-locked:
		if group != nil {
			group.Unlock()
		}
		t.Fatal("Object lock unexpectedly acquired while held")
	}
	mapUpdated := make(chan struct{})
	go func() { layer.putObject(second, &runtimeObject{}); close(mapUpdated) }()
	select {
	case <-mapUpdated:
	case <-time.After(time.Second):
		firstObject.mu.Unlock()
		t.Fatal("ObjectMap mutex was held while waiting for an Object lock")
	}
	firstObject.mu.Unlock()
	group := <-locked
	if group == nil {
		t.Fatal("Object lock acquisition failed")
	}
	group.Unlock()
}

// [ObjectLockGroup]
func TestNamespaceEntryLockGroupIncludesHardLinkTarget(t *testing.T) {
	layer, rootID, _, fileID := initializedReadLayer(t)
	parent := layer.getObject(rootID)
	target := layer.getObject(fileID)
	aliasID := testID("42345678-9abc-4def-8abc-1234567890ab")
	targetID := fileID
	alias := &runtimeObject{header: header{ObjectID: aliasID, Kind: objectKindHardLink, TargetID: &targetID}, file: target.file}
	parent.mu.Lock()
	parent.children["alias"] = alias
	parent.mu.Unlock()
	layer.putObject(aliasID, alias)

	group, err := layer.lockNamespaceEntries(objectLockExclusive, true, namespaceLockEntry{parentID: rootID, name: "alias"})
	if err != nil {
		t.Fatal(err)
	}
	defer group.Unlock()
	locked := make(map[shared.ObjectID]bool, len(group.locked))
	for _, member := range group.locked {
		locked[member.id] = true
	}
	for _, id := range []shared.ObjectID{rootID, aliasID, fileID} {
		if !locked[id] {
			t.Errorf("Object %s was not included in the group", id)
		}
	}
}

// [ObjectLockGroup]
func TestLookupWaitsForParentObjectLock(t *testing.T) {
	layer, rootID, dirID, _ := initializedReadLayer(t)
	group, err := layer.lockObjects(objectLockMemberRequest{id: rootID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	result := make(chan error, 1)
	go func() {
		_, lookupErr := layer.Lookup(LookupRequest{ParentID: rootID, Name: "docs"})
		result <- lookupErr
	}()
	select {
	case err := <-result:
		group.Unlock()
		t.Fatalf("Lookup completed while parent was exclusively locked: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	group.Unlock()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
	if layer.getObject(dirID) == nil {
		t.Fatal("fixture Directory disappeared")
	}
}

// [ObjectLockGroup]
func TestDirectoryContentsGroupIncludesImmediateChildren(t *testing.T) {
	layer, rootID, dirID, _ := initializedReadLayer(t)
	group, err := layer.lockDirectoryContents(rootID, objectLockShared)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Unlock()
	locked := make(map[shared.ObjectID]bool, len(group.locked))
	for _, member := range group.locked {
		locked[member.id] = true
	}
	if !locked[rootID] || !locked[dirID] {
		t.Fatalf("directory contents group omitted parent or child: %#v", locked)
	}
}

// [ObjectLockGroup]
func TestRenameGroupIncludesDestinationAncestorChain(t *testing.T) {
	layer, rootID, dirID, _ := initializedReadLayer(t)
	subID := testID("52345678-9abc-4def-8abc-1234567890ab")
	parent := layer.getObject(dirID)
	parentID := dirID
	sub := &runtimeObject{header: testHeader(objectKindDirectory, subID, &parentID, nil, "nested"), children: make(map[string]*runtimeObject)}
	parent.mu.Lock()
	parent.children["nested"] = sub
	parent.mu.Unlock()
	layer.putObject(subID, sub)
	group, err := layer.lockRenameEntries(rootID, "docs", subID, "moved")
	if err != nil {
		t.Fatal(err)
	}
	defer group.Unlock()
	locked := make(map[shared.ObjectID]bool, len(group.locked))
	for _, member := range group.locked {
		locked[member.id] = true
	}
	for _, id := range []shared.ObjectID{rootID, dirID, subID} {
		if !locked[id] {
			t.Errorf("destination ancestor Object %s was not locked", id)
		}
	}
}

// [ObjectLockGroup]
func TestFileObjectLockModesUseExclusiveForNonFileObjects(t *testing.T) {
	layer, _, directoryID, _ := initializedReadLayer(t)
	group, err := layer.lockFileObjectsWithModes(directoryID, objectLockShared, objectLockExclusive)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Unlock()
	if len(group.locked) != 1 || group.locked[0].id != directoryID || group.locked[0].mode != objectLockExclusive {
		t.Fatalf("Directory lock claim = %#v, want exclusive", group.locked)
	}
}

// [ObjectLockGroup]
func TestFileObjectLockModesUpgradeDirectFileToBackingMode(t *testing.T) {
	layer, _, _, fileID := initializedReadLayer(t)
	group, err := layer.lockFileObjectsWithModes(fileID, objectLockShared, objectLockExclusive)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Unlock()
	if len(group.locked) != 1 || group.locked[0].id != fileID || group.locked[0].mode != objectLockExclusive {
		t.Fatalf("direct File lock claim = %#v, want exclusive", group.locked)
	}
}

// [OrchestrationMapSynchronization]
func TestInitializationWarningsUseDetachedConcurrentSnapshots(t *testing.T) {
	layer := &Orchestration{}
	id := testObjectID(1)
	const writers = 16
	var wait sync.WaitGroup
	wait.Add(writers)
	for i := 0; i < writers; i++ {
		go func() {
			defer wait.Done()
			layer.addInitializationWarning(id, "same warning")
			_ = layer.snapshotInitializationWarnings()
			_ = layer.initializationWarningCount()
			_ = layer.hasInitializationWarning(id)
		}()
	}
	wait.Wait()
	warnings := layer.snapshotInitializationWarnings()
	if len(warnings) != 1 || warnings[0].objectID != id {
		t.Fatalf("warning snapshot = %#v, want one deduplicated warning", warnings)
	}
	warnings[0].reason = "mutated copy"
	if got := layer.snapshotInitializationWarnings()[0].reason; got != "same warning" {
		t.Fatalf("mutating snapshot changed internal warning: %q", got)
	}
}

// [ObjectLockGroup]
func TestConcurrentCreateLookupAndUnlinkShareParentLockProtocol(t *testing.T) {
	fixture := newNamespaceFixture(t)
	layer, rootID := fixture.layer, fixture.rootID
	const workers = 8
	const iterations = 20
	var wait sync.WaitGroup
	errors := make(chan error, workers)
	for worker := 0; worker < workers; worker++ {
		wait.Add(1)
		go func(worker int) {
			defer wait.Done()
			for iteration := 0; iteration < iterations; iteration++ {
				name := fmt.Sprintf("worker-%d-%d", worker, iteration)
				created, err := layer.Create(CreateRequest{ParentID: rootID, Name: name, Mode: 0644})
				if err != nil {
					errors <- fmt.Errorf("Create(%q): %w", name, err)
					return
				}
				lookedUp, err := layer.Lookup(LookupRequest{ParentID: rootID, Name: name})
				if err != nil || lookedUp.ObjectID != created.ObjectID {
					errors <- fmt.Errorf("Lookup(%q) = %+v, %v", name, lookedUp, err)
					return
				}
				if _, err := layer.Unlink(UnlinkRequest{ParentID: rootID, Name: name}); err != nil {
					errors <- fmt.Errorf("Unlink(%q): %w", name, err)
					return
				}
			}
		}(worker)
	}
	wait.Wait()
	close(errors)
	for err := range errors {
		t.Error(err)
	}
	entries, err := layer.ReadDir(ReadDirRequest{ObjectID: rootID})
	if err != nil {
		t.Fatal(err)
	}
	if len(entries.Entries) != 0 {
		t.Fatalf("root entries after concurrent create/unlink = %+v, want empty", entries.Entries)
	}
}

// [ObjectLockGroup]
func TestObjectLockGroupRejectsUnknownLockModes(t *testing.T) {
	group := newObjectLockGroup(&Orchestration{})
	if err := group.Add(testObjectID(1), objectLockMode(2)); err == nil {
		t.Fatal("accepted an unknown Object lock mode")
	}
}

// [ObjectLockGroup]
func TestReadDirWaitsForImmediateChildObjectLock(t *testing.T) {
	layer, rootID, dirID, _ := initializedReadLayer(t)
	group, err := layer.lockObjects(objectLockMemberRequest{id: dirID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	result := make(chan error, 1)
	go func() {
		close(started)
		_, readErr := layer.ReadDir(ReadDirRequest{ObjectID: rootID})
		result <- readErr
	}()
	<-started
	select {
	case err := <-result:
		group.Unlock()
		t.Fatalf("ReadDir completed while an immediate child was exclusively locked: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	group.Unlock()
	if err := <-result; err != nil {
		t.Fatal(err)
	}
}

// [ObjectLockGroup]
func TestHardLinkAliasesShareBackingFileLock(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{ParentID: fixture.rootID, Name: "source", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	alias, err := fixture.layer.Link(LinkRequest{SourceID: created.ObjectID, ParentID: fixture.rootID, Name: "alias"})
	if err != nil {
		t.Fatal(err)
	}
	group, err := fixture.layer.lockFileObjectsWithModes(alias.ObjectID, objectLockShared, objectLockExclusive)
	if err != nil {
		t.Fatal(err)
	}
	defer group.Unlock()

	locked := make(map[shared.ObjectID]objectLockMode, len(group.locked))
	for _, member := range group.locked {
		locked[member.id] = member.mode
	}
	if locked[alias.ObjectID] != objectLockShared || locked[created.ObjectID] != objectLockExclusive {
		t.Fatalf("HardLink lock set = %#v, want shared alias and exclusive backing File", locked)
	}

	started := make(chan struct{})
	completed := make(chan error, 1)
	go func() {
		close(started)
		other, lockErr := fixture.layer.lockFileObjects(created.ObjectID, objectLockShared)
		if lockErr == nil {
			other.Unlock()
		}
		completed <- lockErr
	}()
	<-started
	select {
	case err := <-completed:
		t.Fatalf("direct File operation bypassed the backing lock held through its HardLink: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	group.Unlock()
	if err := <-completed; err != nil {
		t.Fatal(err)
	}
}

// [ObjectLockGroup] [RenameAncestorLockCondition]
func TestRenameWaitsForDestinationAncestorLock(t *testing.T) {
	fixture := newNamespaceFixture(t)
	ancestor, err := fixture.layer.Mkdir(MkdirRequest{ParentID: fixture.rootID, Name: "destination-ancestor", Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	directory, err := fixture.layer.Mkdir(MkdirRequest{ParentID: ancestor.ObjectID, Name: "destination", Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	source, err := fixture.layer.Mkdir(MkdirRequest{ParentID: fixture.rootID, Name: "source-directory", Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	group, err := fixture.layer.lockObjects(objectLockMemberRequest{id: ancestor.ObjectID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	completed := make(chan error, 1)
	go func() {
		close(started)
		_, renameErr := fixture.layer.Rename(RenameRequest{
			SourceParentID: fixture.rootID, SourceName: "source-directory",
			DestinationParentID: directory.ObjectID, DestinationName: "moved",
		})
		completed <- renameErr
	}()
	<-started
	select {
	case err := <-completed:
		group.Unlock()
		t.Fatalf("Rename completed while its destination ancestor was exclusively locked: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	group.Unlock()
	if err := <-completed; err != nil {
		t.Fatal(err)
	}
	moved, err := fixture.layer.Lookup(LookupRequest{ParentID: directory.ObjectID, Name: "moved"})
	if err != nil || moved.ObjectID != source.ObjectID {
		t.Fatalf("Lookup(moved) = %+v, %v; expected the moved Directory", moved, err)
	}
}

// [ObjectLockGroup] [RenameAncestorLockCondition]
func TestFileRenameDoesNotLockStrictDestinationAncestors(t *testing.T) {
	fixture := newNamespaceFixture(t)
	sourceParent, err := fixture.layer.Mkdir(MkdirRequest{ParentID: fixture.rootID, Name: "source-parent", Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	destinationParent, err := fixture.layer.Mkdir(MkdirRequest{ParentID: fixture.rootID, Name: "destination-parent", Mode: 0755})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Create(CreateRequest{ParentID: sourceParent.ObjectID, Name: "source", Mode: 0644}); err != nil {
		t.Fatal(err)
	}
	group, err := fixture.layer.lockObjects(objectLockMemberRequest{id: fixture.rootID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	completed := make(chan error, 1)
	go func() {
		_, renameErr := fixture.layer.Rename(RenameRequest{
			SourceParentID: sourceParent.ObjectID, SourceName: "source",
			DestinationParentID: destinationParent.ObjectID, DestinationName: "moved",
		})
		completed <- renameErr
	}()
	select {
	case err := <-completed:
		if err != nil {
			group.Unlock()
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		group.Unlock()
		t.Fatal("File Rename waited for a strict destination ancestor that it does not traverse")
	}
	group.Unlock()
}

// [ObjectLockGroup]
func TestUnlinkHardLinkWaitsForBackingFileObjectLock(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{ParentID: fixture.rootID, Name: "source", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	alias, err := fixture.layer.Link(LinkRequest{SourceID: created.ObjectID, ParentID: fixture.rootID, Name: "alias"})
	if err != nil {
		t.Fatal(err)
	}
	group, err := fixture.layer.lockObjects(objectLockMemberRequest{id: created.ObjectID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	completed := make(chan error, 1)
	go func() {
		close(started)
		_, unlinkErr := fixture.layer.Unlink(UnlinkRequest{ParentID: fixture.rootID, Name: "alias"})
		completed <- unlinkErr
	}()
	<-started
	select {
	case err := <-completed:
		group.Unlock()
		t.Fatalf("Unlink completed while backing File was exclusively locked: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	group.Unlock()
	if err := <-completed; err != nil {
		t.Fatal(err)
	}
	if fixture.layer.getObject(alias.ObjectID).header.Deleted != true {
		t.Fatal("HardLink was not deleted after backing File lock became available")
	}
}

// [ObjectLockGroup] [ReleaseObjectLockCondition]
func TestReleaseTakesObjectLockOnlyForLastDeletedFileHandle(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{ParentID: fixture.rootID, Name: "open-file", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	first, err := fixture.layer.Open(OpenRequest{ObjectID: created.ObjectID})
	if err != nil {
		t.Fatal(err)
	}
	second, err := fixture.layer.Open(OpenRequest{ObjectID: created.ObjectID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := fixture.layer.Unlink(UnlinkRequest{ParentID: fixture.rootID, Name: "open-file"}); err != nil {
		t.Fatal(err)
	}

	group, err := fixture.layer.lockObjects(objectLockMemberRequest{id: created.ObjectID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	firstStarted := make(chan struct{})
	firstReleased := make(chan error, 1)
	go func() {
		close(firstStarted)
		_, releaseErr := fixture.layer.Release(ReleaseRequest{Handle: first.Handle})
		firstReleased <- releaseErr
	}()
	<-firstStarted
	select {
	case err := <-firstReleased:
		if err != nil {
			group.Unlock()
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		group.Unlock()
		t.Fatal("non-last Release waited for the backing Object lock")
	}

	lastStarted := make(chan struct{})
	lastReleased := make(chan error, 1)
	go func() {
		close(lastStarted)
		_, releaseErr := fixture.layer.Release(ReleaseRequest{Handle: second.Handle})
		lastReleased <- releaseErr
	}()
	<-lastStarted
	select {
	case err := <-lastReleased:
		group.Unlock()
		t.Fatalf("last deleted-file Release completed without its Object lock: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	group.Unlock()
	if err := <-lastReleased; err != nil {
		t.Fatal(err)
	}
	if fixture.layer.deletionCount() != 1 {
		t.Fatalf("deletion queue count = %d, want 1", fixture.layer.deletionCount())
	}
}

// [ObjectLockGroup] [FlushObjectLockCondition]
func TestCleanFlushDoesNotTakeObjectLockAndDirtyFlushDoes(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{ParentID: fixture.rootID, Name: "flush-file", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	opened, err := fixture.layer.Open(OpenRequest{ObjectID: created.ObjectID, Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatal(err)
	}
	defer fixture.layer.Release(ReleaseRequest{Handle: opened.Handle})

	group, err := fixture.layer.lockObjects(objectLockMemberRequest{id: created.ObjectID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	cleanFlush := make(chan error, 1)
	go func() {
		_, flushErr := fixture.layer.Flush(FlushRequest{Handle: opened.Handle})
		cleanFlush <- flushErr
	}()
	select {
	case err := <-cleanFlush:
		if err != nil {
			group.Unlock()
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		group.Unlock()
		t.Fatal("clean non-sync Flush waited for the backing Object lock")
	}
	group.Unlock()

	if _, err := fixture.layer.Write(WriteRequest{Handle: opened.Handle, ObjectID: created.ObjectID, Data: []byte("dirty")}); err != nil {
		t.Fatal(err)
	}
	group, err = fixture.layer.lockObjects(objectLockMemberRequest{id: created.ObjectID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	dirtyStarted := make(chan struct{})
	dirtyFlush := make(chan error, 1)
	go func() {
		close(dirtyStarted)
		_, flushErr := fixture.layer.Flush(FlushRequest{Handle: opened.Handle})
		dirtyFlush <- flushErr
	}()
	<-dirtyStarted
	select {
	case err := <-dirtyFlush:
		group.Unlock()
		t.Fatalf("dirty Flush completed without the backing Object lock: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	group.Unlock()
	if err := <-dirtyFlush; err != nil {
		t.Fatal(err)
	}
}

// [ObjectLockGroup] [CleanupCandidateSnapshotLockScope]
func TestCleanupCandidateBootstrapUsesSharedObjectLock(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{ParentID: fixture.rootID, Name: "cleanup-scan", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	group, err := fixture.layer.lockObjects(objectLockMemberRequest{id: created.ObjectID, mode: objectLockShared})
	if err != nil {
		t.Fatal(err)
	}
	completed := make(chan error, 1)
	go func() {
		completed <- func() error {
			_, err := fixture.layer.initializeCleanupCandidateQueue(context.Background())
			return err
		}()
	}()
	select {
	case err := <-completed:
		if err != nil {
			group.Unlock()
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		group.Unlock()
		t.Fatal("read-only Cleanup candidate bootstrap required an exclusive Object lock")
	}
	group.Unlock()
}

// [ObjectLockGroup] [WriteObjectLockCondition]
func TestEmptyWriteDoesNotTakeObjectLock(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{ParentID: fixture.rootID, Name: "empty-write", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	opened, err := fixture.layer.Open(OpenRequest{ObjectID: created.ObjectID, Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatal(err)
	}
	defer fixture.layer.Release(ReleaseRequest{Handle: opened.Handle})
	group, err := fixture.layer.lockObjects(objectLockMemberRequest{id: created.ObjectID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	completed := make(chan error, 1)
	go func() {
		_, writeErr := fixture.layer.Write(WriteRequest{Handle: opened.Handle, ObjectID: created.ObjectID})
		completed <- writeErr
	}()
	select {
	case err := <-completed:
		if err != nil {
			group.Unlock()
			t.Fatal(err)
		}
	case <-time.After(time.Second):
		group.Unlock()
		t.Fatal("empty Write waited for the backing Object lock")
	}
	group.Unlock()
}

// [CleanupCandidateSnapshotLockScope] [OrchestrationMapSynchronization]
func TestCleanupCandidateSnapshotSynchronizesWithReadThroughCacheInsertion(t *testing.T) {
	fixture := newWriteFixture(t)
	file := fixture.layer.getObject(fixture.fileID).file
	file.mu.RLock()
	var wait sync.WaitGroup
	wait.Add(1)
	go func() {
		defer wait.Done()
		for index := 0; index < 1000; index++ {
			file.stripeCacheMu.Lock()
			file.stripeCache[uint64(index+1)] = &stripeCacheEntry{data: []byte{byte(index)}}
			delete(file.stripeCache, uint64(index+1))
			file.stripeCacheMu.Unlock()
		}
	}()
	object := fixture.layer.getObject(fixture.fileID)
	object.mu.RLock()
	for index := 0; index < 20; index++ {
		_ = hasDirtyStripeCacheLocked(file)
		if _, err := fixture.layer.cleanupCandidatesForObjectLocked(context.Background(), fixture.fileID, object); err != nil {
			object.mu.RUnlock()
			file.mu.RUnlock()
			wait.Wait()
			t.Fatal(err)
		}
	}
	object.mu.RUnlock()
	file.mu.RUnlock()
	wait.Wait()
}

// [ObjectLockGroup]
func TestGetAttrDirectoryWaitsForImmediateChildObjectLock(t *testing.T) {
	layer, rootID, dirID, _ := initializedReadLayer(t)
	group, err := layer.lockObjects(objectLockMemberRequest{id: dirID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	completed := make(chan error, 1)
	go func() {
		close(started)
		_, attrErr := layer.GetAttr(GetAttrRequest{ObjectID: rootID})
		completed <- attrErr
	}()
	<-started
	select {
	case err := <-completed:
		group.Unlock()
		t.Fatalf("GetAttr completed while a Directory child was exclusively locked: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	group.Unlock()
	if err := <-completed; err != nil {
		t.Fatal(err)
	}
}

// [ObjectLockGroup]
func TestFsyncTakesObjectLockEvenWhenCacheIsClean(t *testing.T) {
	fixture := newNamespaceFixture(t)
	created, err := fixture.layer.Create(CreateRequest{ParentID: fixture.rootID, Name: "fsync-file", Mode: 0644})
	if err != nil {
		t.Fatal(err)
	}
	opened, err := fixture.layer.Open(OpenRequest{ObjectID: created.ObjectID, Flags: uint32(syscall.O_RDWR)})
	if err != nil {
		t.Fatal(err)
	}
	defer fixture.layer.Release(ReleaseRequest{Handle: opened.Handle})
	group, err := fixture.layer.lockObjects(objectLockMemberRequest{id: created.ObjectID, mode: objectLockShared})
	if err != nil {
		t.Fatal(err)
	}
	started := make(chan struct{})
	completed := make(chan error, 1)
	go func() {
		close(started)
		_, fsyncErr := fixture.layer.Fsync(FsyncRequest{Handle: opened.Handle})
		completed <- fsyncErr
	}()
	<-started
	select {
	case err := <-completed:
		group.Unlock()
		t.Fatalf("Fsync completed without the Object lock: %v", err)
	case <-time.After(20 * time.Millisecond):
	}
	group.Unlock()
	if err := <-completed; err != nil {
		t.Fatal(err)
	}
}

func TestObjectLockDiagnosticsIdentifyHolderAndWaiter(t *testing.T) {
	objectID := testObjectID(91)
	var logOutput bytes.Buffer
	layer := &Orchestration{
		objects:               map[shared.ObjectID]*runtimeObject{objectID: {}},
		logger:                slog.New(slog.NewTextHandler(&logOutput, &slog.HandlerOptions{Level: slog.LevelDebug})),
		objectLockDiagnostics: objectLockDiagnostics{enabled: true},
	}

	owner, err := layer.lockObjects(objectLockMemberRequest{id: objectID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}

	waiterDone := make(chan struct{})
	go func() {
		defer close(waiterDone)
		waiter, lockErr := layer.lockObjects(objectLockMemberRequest{id: objectID, mode: objectLockShared})
		if lockErr == nil {
			waiter.Unlock()
		}
	}()

	deadline := time.Now().Add(time.Second)
	for {
		layer.objectLockDiagnostics.mu.Lock()
		waiting := false
		for _, group := range layer.objectLockDiagnostics.groups {
			if group.WaitObjectID == objectID.String() {
				waiting = true
				break
			}
		}
		layer.objectLockDiagnostics.mu.Unlock()
		if waiting {
			break
		}
		if time.Now().After(deadline) {
			owner.Unlock()
			t.Fatal("shared waiter did not register its pending Object lock")
		}
		time.Sleep(time.Millisecond)
	}

	holders := layer.objectLockDiagnostics.holders(objectID)
	if len(holders) != 1 {
		owner.Unlock()
		t.Fatalf("active holders = %d, want 1: %+v", len(holders), holders)
	}
	if holders[0].GoroutineID == 0 || !strings.Contains(holders[0].Operation, "TestObjectLockDiagnosticsIdentifyHolderAndWaiter") {
		owner.Unlock()
		t.Fatalf("holder identity is incomplete: %+v", holders[0])
	}
	if len(holders[0].Members) != 1 || holders[0].Members[0].Mode != "exclusive" || holders[0].Members[0].ObjectID != objectID.String() {
		owner.Unlock()
		t.Fatalf("holder lock details are incorrect: %+v", holders[0])
	}
	if !strings.Contains(holders[0].AcquisitionSite, "TestObjectLockDiagnosticsIdentifyHolderAndWaiter") {
		owner.Unlock()
		t.Fatalf("holder acquisition site does not identify the call site: %s", holders[0].AcquisitionSite)
	}

	layer.reportObjectLockWait("test waiter", objectID, objectLockShared, time.Now().Add(-6*time.Second), currentGoroutineID())
	layer.reportObjectLockWait("second test waiter", objectID, objectLockShared, time.Now().Add(-6*time.Second), currentGoroutineID())
	if strings.Count(logOutput.String(), "Object lock wait exceeded diagnostic threshold") != 1 {
		owner.Unlock()
		t.Fatalf("lock wait reports were not throttled: %s", logOutput.String())
	}
	if !strings.Contains(logOutput.String(), "active_lock_holders") || !strings.Contains(logOutput.String(), holders[0].Operation) {
		owner.Unlock()
		t.Fatalf("lock wait diagnostic omitted holder details: %s", logOutput.String())
	}

	owner.Unlock()
	select {
	case <-waiterDone:
	case <-time.After(time.Second):
		t.Fatal("shared waiter did not proceed after exclusive owner released")
	}
	layer.objectLockDiagnostics.mu.Lock()
	defer layer.objectLockDiagnostics.mu.Unlock()
	if len(layer.objectLockDiagnostics.groups) != 0 {
		t.Fatalf("diagnostic groups leaked after Unlock: %+v", layer.objectLockDiagnostics.groups)
	}
}

type objectLockTraceEvent struct {
	operation string
	metadata  shared.TraceMetadata
}

type objectLockTraceRecorder struct {
	events []objectLockTraceEvent
}

func (*objectLockTraceRecorder) IsEnabled() bool { return true }
func (recorder *objectLockTraceRecorder) Record(operation string, _ time.Time, _ error) {
	recorder.events = append(recorder.events, objectLockTraceEvent{operation: operation})
}
func (recorder *objectLockTraceRecorder) RecordWithMetadata(operation string, _ time.Time, _ error, metadata shared.TraceMetadata) {
	recorder.events = append(recorder.events, objectLockTraceEvent{operation: operation, metadata: metadata})
}

func TestObjectLockGroupRecordsWaitAndHoldTrace(t *testing.T) {
	objectID := testObjectID(92)
	recorder := &objectLockTraceRecorder{}
	layer := &Orchestration{
		objects: map[shared.ObjectID]*runtimeObject{objectID: {}},
		trace:   recorder,
	}

	group, err := layer.lockObjects(objectLockMemberRequest{id: objectID, mode: objectLockExclusive})
	if err != nil {
		t.Fatal(err)
	}
	group.Unlock()

	if len(recorder.events) != 2 {
		t.Fatalf("trace events = %d, want Object lock wait and hold: %+v", len(recorder.events), recorder.events)
	}
	if recorder.events[0].operation != "Orchestration.ObjectLockWait" || recorder.events[1].operation != "Orchestration.ObjectLockHold" {
		t.Fatalf("trace operation order = %q, %q", recorder.events[0].operation, recorder.events[1].operation)
	}
	for _, event := range recorder.events {
		if event.metadata.ObjectID != objectID.String() {
			t.Errorf("%s ObjectID = %q, want %q", event.operation, event.metadata.ObjectID, objectID.String())
		}
	}
}
