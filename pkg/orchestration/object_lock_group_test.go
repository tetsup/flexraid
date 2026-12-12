package orchestration

import (
	"fmt"
	"sync"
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
		_, lookupErr := layer.LookupLocked(LookupRequest{ParentID: rootID, Name: "docs"})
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
				created, err := layer.CreateLocked(CreateRequest{ParentID: rootID, Name: name, Mode: 0644})
				if err != nil {
					errors <- fmt.Errorf("Create(%q): %w", name, err)
					return
				}
				lookedUp, err := layer.LookupLocked(LookupRequest{ParentID: rootID, Name: name})
				if err != nil || lookedUp.ObjectID != created.ObjectID {
					errors <- fmt.Errorf("Lookup(%q) = %+v, %v", name, lookedUp, err)
					return
				}
				if _, err := layer.UnlinkLocked(UnlinkRequest{ParentID: rootID, Name: name}); err != nil {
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
	entries, err := layer.ReadDirLocked(ReadDirRequest{ObjectID: rootID})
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
