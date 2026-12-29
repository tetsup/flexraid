package orchestration

import (
	"encoding/binary"
	"errors"
	"reflect"
	"strings"
	"testing"

	"github.com/tetsup/flexraid/pkg/shared"
)

func testID(value string) shared.ObjectID {
	id, err := shared.ParseObjectID(value)
	if err != nil {
		panic(err)
	}
	return id
}

func testHeader(kind shared.ObjectKind, id shared.ObjectID, parent, target *shared.ObjectID, name string) header {
	h := sampleHeader()
	h.Kind, h.ObjectID, h.ParentID, h.TargetID, h.Name = kind, id, parent, target, name
	h.Deleted = false
	if kind != objectKindHardLink {
		h.TargetID = nil
	}
	return h
}

func encodeInitial(t *testing.T, h header) initialObject {
	t.Helper()
	data, err := h.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	return initialObject{objectID: h.ObjectID, data: data, stripe0Data: append([]byte(nil), data...)}
}

// MetricsContractTest: protected-object-changed
// MetricsContractTest: initialization-warning-changed
func TestDecodeInitialHeader(t *testing.T) {
	want := sampleHeader()
	data, err := want.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	data = append(data, []byte("stripe tail")...)
	got, err := decodeInitialHeader(want.ObjectID, data)
	if err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("got %#v, want %#v", got, want)
	}
}

func TestDecodeInitialHeaderRejectsInvalidInput(t *testing.T) {
	want := sampleHeader()
	data, err := want.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name     string
		objectID shared.ObjectID
		data     []byte
		wantErr  error
	}{
		{name: "short data", objectID: want.ObjectID, data: data[:headerSize-1], wantErr: errInvalidHeader},
		{name: "object ID mismatch", objectID: testID("22345678-9abc-4def-8abc-1234567890ab"), data: data, wantErr: errInvalidHeader},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := decodeInitialHeader(tt.objectID, tt.data)
			if !errors.Is(err, tt.wantErr) {
				t.Fatalf("got %v, want %v", err, tt.wantErr)
			}
		})
	}
}

func encodeInitialWithRawName(t *testing.T, h header, name []byte) initialObject {
	t.Helper()
	if h.Kind == objectKindDirectory && h.ParentID == nil {
		h.Name = ""
	} else {
		h.Name = "valid-name"
	}
	data := mustMarshalHeader(t, h)
	const nameLengthOffset = 2 + 1 + 16 + 1 + 16 + 1 + 1 + 16
	const nameOffset = nameLengthOffset + 2
	binary.BigEndian.PutUint16(data[nameLengthOffset:nameOffset], uint16(len(name)))
	clear(data[nameOffset : nameOffset+maxNameSize])
	copy(data[nameOffset:nameOffset+maxNameSize], name)
	return initialObject{objectID: h.ObjectID, data: data}
}

func TestInitializeProtectsObjectsWithInvalidNames(t *testing.T) {
	tests := []struct {
		name      string
		nameBytes []byte
		deleted   bool
	}{
		{name: "empty"},
		{name: "dot", nameBytes: []byte(".")},
		{name: "dot dot", nameBytes: []byte("..")},
		{name: "slash", nameBytes: []byte("bad/name")},
		{name: "NUL", nameBytes: []byte("bad\x00name")},
		{name: "invalid UTF-8", nameBytes: []byte{0xff}},
		{name: "256 bytes", nameBytes: []byte(strings.Repeat("x", maxNameSize+1))},
		{name: "deleted invalid Name", nameBytes: []byte("bad/name"), deleted: true},
	}
	for index, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
			objectID := testID([]string{
				"22345678-9abc-4def-8abc-1234567890ab",
				"32345678-9abc-4def-8abc-1234567890ab",
				"42345678-9abc-4def-8abc-1234567890ab",
				"52345678-9abc-4def-8abc-1234567890ab",
				"62345678-9abc-4def-8abc-1234567890ab",
				"72345678-9abc-4def-8abc-1234567890ab",
				"82345678-9abc-4def-8abc-1234567890ab",
				"92345678-9abc-4def-8abc-1234567890ab",
			}[index])
			root := testHeader(objectKindDirectory, rootID, nil, nil, "")
			parentID := rootID
			file := testHeader(objectKindFile, objectID, &parentID, nil, "valid-name")
			file.Deleted = test.deleted
			layer := &Orchestration{}
			if err := layer.initialize([]initialObject{
				encodeInitial(t, root), encodeInitialWithRawName(t, file, test.nameBytes),
			}); err != nil {
				t.Fatal(err)
			}
			if _, exists := layer.root.children[string(test.nameBytes)]; exists {
				t.Fatal("invalid Name was exposed in Namespace")
			}
			_, protected := layer.protectedObjects[objectID]
			_, queued := layer.deletionQueue[objectID]
			if test.deleted {
				if protected || layer.hasInitializationWarning(objectID) || !queued {
					t.Fatalf("deleted Object state: protected=%v warning=%v queued=%v", protected, layer.hasInitializationWarning(objectID), queued)
				}
			} else if !protected || !layer.hasInitializationWarning(objectID) || queued {
				t.Fatalf("active invalid Name Object state: protected=%v warning=%v queued=%v", protected, layer.hasInitializationWarning(objectID), queued)
			}
		})
	}
}

func TestInitializeRejectsRootWithNonEmptyName(t *testing.T) {
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	root := testHeader(objectKindDirectory, rootID, nil, nil, "root")
	layer := &Orchestration{}
	err := layer.initialize([]initialObject{encodeInitialWithRawName(t, root, []byte("root"))})
	if !errors.Is(err, errInvalidNamespace) {
		t.Fatalf("initialize error = %v, want errInvalidNamespace", err)
	}
}

func TestInitializeBuildsNamespaceAndResolvesHardLinks(t *testing.T) {
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	fileID := testID("22345678-9abc-4def-8abc-1234567890ab")
	backingID := testID("32345678-9abc-4def-8abc-1234567890ab")
	linkID := testID("42345678-9abc-4def-8abc-1234567890ab")
	root := testHeader(objectKindDirectory, rootID, nil, nil, "")
	file := testHeader(objectKindFile, fileID, &rootID, nil, "ordinary")
	backing := testHeader(objectKindFile, backingID, nil, nil, "backing-data")
	link := testHeader(objectKindHardLink, linkID, &rootID, &backingID, "linked")

	layer := &Orchestration{}
	if err := layer.initialize([]initialObject{
		encodeInitial(t, link), encodeInitial(t, backing), encodeInitial(t, file), encodeInitial(t, root),
	}); err != nil {
		t.Fatal(err)
	}
	if layer.root == nil || layer.root.header.ObjectID != rootID {
		t.Fatal("root was not restored")
	}
	for _, id := range []shared.ObjectID{fileID, backingID} {
		file := layer.objects[id].file
		if file == nil || len(file.stripeCache) != 1 || file.stripeCache[0] == nil || file.stripeCache[0].state != stripeCacheClean {
			t.Fatalf("initialized Object %s cache = %#v, want only clean Stripe 0", id, file)
		}
	}
	if layer.root.children["ordinary"] != layer.objects[fileID] || layer.root.children["linked"] != layer.objects[linkID] {
		t.Fatal("directory children were not reconstructed")
	}
	if layer.objects[fileID].file == nil || layer.objects[linkID].file == nil {
		t.Fatal("runtime file backing is missing")
	}
	if layer.objects[linkID].file != layer.objects[backingID].file {
		t.Fatal("HardLink does not share its File runtime backing")
	}
	if len(layer.protectedObjects) != 0 || len(layer.warnings) != 0 {
		t.Fatalf("valid namespace unexpectedly protected objects or warned: %v %v", layer.protectedObjects, layer.warnings)
	}
}

func TestInitializeProtectsBrokenHardLinkAndOrphanWithoutFailing(t *testing.T) {
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	linkID := testID("42345678-9abc-4def-8abc-1234567890ab")
	missingTarget := testID("52345678-9abc-4def-8abc-1234567890ab")
	orphanID := testID("62345678-9abc-4def-8abc-1234567890ab")
	orphanParent := testID("72345678-9abc-4def-8abc-1234567890ab")
	detachedID := testID("82345678-9abc-4def-8abc-1234567890ab")
	root := testHeader(objectKindDirectory, rootID, nil, nil, "")
	link := testHeader(objectKindHardLink, linkID, &rootID, &missingTarget, "broken")
	orphan := testHeader(objectKindFile, orphanID, &orphanParent, nil, "orphan")
	detached := testHeader(objectKindFile, detachedID, nil, nil, "detached")

	layer := &Orchestration{}
	if err := layer.initialize([]initialObject{
		encodeInitial(t, root), encodeInitial(t, link), encodeInitial(t, orphan), encodeInitial(t, detached),
	}); err != nil {
		t.Fatal(err)
	}
	if _, exists := layer.root.children["broken"]; exists {
		t.Fatal("broken HardLink was exposed in Namespace")
	}
	for _, id := range []shared.ObjectID{linkID, orphanID, detachedID} {
		if _, protected := layer.protectedObjects[id]; !protected {
			t.Errorf("object %s is not protected", id)
		}
		if !layer.hasInitializationWarning(id) {
			t.Errorf("protected object %s did not produce a warning", id)
		}
	}
}

func TestInitializeProtectsAllObjectsWithDuplicateNames(t *testing.T) {
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	firstID := testID("22345678-9abc-4def-8abc-1234567890ab")
	secondID := testID("32345678-9abc-4def-8abc-1234567890ab")
	healthyID := testID("42345678-9abc-4def-8abc-1234567890ab")

	root := testHeader(objectKindDirectory, rootID, nil, nil, "")
	first := testHeader(objectKindFile, firstID, &rootID, nil, "duplicate")
	second := testHeader(objectKindFile, secondID, &rootID, nil, "duplicate")
	healthy := testHeader(objectKindFile, healthyID, &rootID, nil, "healthy")

	layer := &Orchestration{}
	if err := layer.initialize([]initialObject{
		encodeInitial(t, root), encodeInitial(t, first), encodeInitial(t, second), encodeInitial(t, healthy),
	}); err != nil {
		t.Fatalf("initialize duplicate Namespace names: %v", err)
	}

	if layer.root.children["healthy"] != layer.objects[healthyID] {
		t.Fatal("valid sibling was excluded with duplicate-name Objects")
	}
	if _, exists := layer.root.children["duplicate"]; exists {
		t.Fatal("duplicate Name was exposed in Namespace")
	}
	for _, id := range []shared.ObjectID{firstID, secondID} {
		if _, protected := layer.protectedObjects[id]; !protected {
			t.Errorf("Object %s with duplicate Name was not protected", id)
		}
		if !layer.hasInitializationWarning(id) {
			t.Errorf("Object %s with duplicate Name did not produce a warning", id)
		}
	}
	if _, protected := layer.protectedObjects[healthyID]; protected || layer.hasInitializationWarning(healthyID) {
		t.Fatal("valid sibling was unexpectedly protected or warned")
	}
}

func TestInitializeProtectsSymlinkWithIncompleteTarget(t *testing.T) {
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	symlinkID := testID("22345678-9abc-4def-8abc-1234567890ab")
	root := testHeader(objectKindDirectory, rootID, nil, nil, "")
	parentID := rootID
	symlink := testHeader(objectKindSymlink, symlinkID, &parentID, nil, "broken-link")
	symlink.Size = 8

	layer := &Orchestration{}
	if err := layer.initialize([]initialObject{encodeInitial(t, root), encodeInitial(t, symlink)}); err != nil {
		t.Fatalf("initialize Symlink with incomplete target data: %v", err)
	}
	if _, exists := layer.root.children["broken-link"]; exists {
		t.Fatal("Symlink with incomplete target data was exposed in Namespace")
	}
	if _, protected := layer.protectedObjects[symlinkID]; !protected {
		t.Fatal("Symlink with incomplete target data was not protected")
	}
	if !layer.hasInitializationWarning(symlinkID) {
		t.Fatal("Symlink with incomplete target data did not produce a warning")
	}
}

func TestInitializeExcludesHardLinkWithNonFileTargetOnly(t *testing.T) {
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	targetID := testID("22345678-9abc-4def-8abc-1234567890ab")
	linkID := testID("32345678-9abc-4def-8abc-1234567890ab")
	childID := testID("42345678-9abc-4def-8abc-1234567890ab")

	root := testHeader(objectKindDirectory, rootID, nil, nil, "")
	target := testHeader(objectKindDirectory, targetID, &rootID, nil, "target-directory")
	link := testHeader(objectKindHardLink, linkID, &rootID, &targetID, "invalid-link")
	child := testHeader(objectKindFile, childID, &targetID, nil, "child-file")

	layer := &Orchestration{}
	if err := layer.initialize([]initialObject{
		encodeInitial(t, root), encodeInitial(t, target), encodeInitial(t, link), encodeInitial(t, child),
	}); err != nil {
		t.Fatalf("initialize HardLink with non-File target: %v", err)
	}

	if layer.root.children["target-directory"] != layer.objects[targetID] {
		t.Fatal("valid Directory target was excluded with the invalid HardLink")
	}
	if layer.objects[targetID].children["child-file"] != layer.objects[childID] {
		t.Fatal("valid descendants of the Directory target were excluded")
	}
	if _, exists := layer.root.children["invalid-link"]; exists {
		t.Fatal("HardLink with non-File target was exposed in Namespace")
	}
	if _, protected := layer.protectedObjects[linkID]; !protected {
		t.Fatal("invalid HardLink was not protected")
	}
	if _, protected := layer.protectedObjects[targetID]; protected {
		t.Fatal("valid non-File target was incorrectly protected")
	}
	if !layer.hasInitializationWarning(linkID) {
		t.Fatal("invalid HardLink did not produce an initialization warning")
	}
	if layer.hasInitializationWarning(targetID) {
		t.Fatal("valid target Directory unexpectedly produced an initialization warning")
	}
}

func TestInitializeProtectsObjectsWithInvalidDirectoryParents(t *testing.T) {
	tests := []struct {
		name       string
		parentKind shared.ObjectKind
		parentMode string
	}{
		{name: "missing parent", parentMode: "missing"},
		{name: "parent is not a Directory", parentKind: objectKindFile, parentMode: "active"},
		{name: "parent is deleted", parentKind: objectKindDirectory, parentMode: "deleted"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
			parentID := testID("22345678-9abc-4def-8abc-1234567890ab")
			childID := testID("32345678-9abc-4def-8abc-1234567890ab")
			root := testHeader(objectKindDirectory, rootID, nil, nil, "")
			childParentID := parentID
			child := testHeader(objectKindFile, childID, &childParentID, nil, "child")
			initial := []initialObject{encodeInitial(t, root)}

			if test.parentMode != "missing" {
				parentParentID := rootID
				parent := testHeader(test.parentKind, parentID, &parentParentID, nil, "parent")
				if test.parentMode == "deleted" {
					parent.Deleted = true
				}
				initial = append(initial, encodeInitial(t, parent))
			}
			initial = append(initial, encodeInitial(t, child))

			layer := &Orchestration{}
			if err := layer.initialize(initial); err != nil {
				t.Fatalf("initialize invalid parent relationship: %v", err)
			}
			if _, protected := layer.protectedObjects[childID]; !protected {
				t.Fatal("Object with invalid Directory parent was not protected")
			}
			if !layer.hasInitializationWarning(childID) {
				t.Fatal("Object with invalid Directory parent did not produce a warning")
			}
			if _, exists := layer.root.children["child"]; exists {
				t.Fatal("Object with invalid Directory parent was exposed in Namespace")
			}
			if test.parentMode == "active" {
				if layer.root.children["parent"] != layer.objects[parentID] {
					t.Fatal("valid File parent entry was unexpectedly excluded")
				}
			}
		})
	}
}

func TestInitializeProtectsHardLinkWithUnavailableFileTarget(t *testing.T) {
	tests := []struct {
		name        string
		deleted     bool
		invalidName bool
	}{
		{name: "deleted target", deleted: true},
		{name: "target excluded for invalid Name", invalidName: true},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
			targetID := testID("22345678-9abc-4def-8abc-1234567890ab")
			linkID := testID("32345678-9abc-4def-8abc-1234567890ab")
			root := testHeader(objectKindDirectory, rootID, nil, nil, "")
			target := testHeader(objectKindFile, targetID, nil, nil, "backing")
			target.Deleted = test.deleted
			link := testHeader(objectKindHardLink, linkID, &rootID, &targetID, "link")

			initial := []initialObject{encodeInitial(t, root)}
			if test.invalidName {
				initial = append(initial, encodeInitialWithRawName(t, target, []byte("bad/name")))
			} else {
				initial = append(initial, encodeInitial(t, target))
			}
			initial = append(initial, encodeInitial(t, link))

			layer := &Orchestration{}
			if err := layer.initialize(initial); err != nil {
				t.Fatalf("initialize HardLink with unavailable target: %v", err)
			}
			if _, exists := layer.root.children["link"]; exists {
				t.Fatal("HardLink with unavailable File target was exposed")
			}
			if _, protected := layer.protectedObjects[linkID]; !protected || !layer.hasInitializationWarning(linkID) {
				t.Fatal("invalid HardLink was not protected and warned")
			}
			if test.deleted {
				if _, protected := layer.protectedObjects[targetID]; protected || layer.hasInitializationWarning(targetID) {
					t.Fatal("deleted target was unexpectedly protected or warned")
				}
				if _, queued := layer.deletionQueue[targetID]; !queued {
					t.Fatal("deleted target was not queued for deletion")
				}
			} else if _, protected := layer.protectedObjects[targetID]; !protected || !layer.hasInitializationWarning(targetID) {
				t.Fatal("target excluded for invalid Name was not protected and warned")
			}
		})
	}
}

func TestInitializeWarnsProtectedFileReferencedByReachableHardLink(t *testing.T) {
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	fileID := testID("22345678-9abc-4def-8abc-1234567890ab")
	linkID := testID("32345678-9abc-4def-8abc-1234567890ab")
	missingParentID := testID("42345678-9abc-4def-8abc-1234567890ab")

	root := testHeader(objectKindDirectory, rootID, nil, nil, "")
	file := testHeader(objectKindFile, fileID, &missingParentID, nil, "broken-direct-entry")
	link := testHeader(objectKindHardLink, linkID, &rootID, &fileID, "valid-hard-link")

	layer := &Orchestration{}
	if err := layer.initialize([]initialObject{
		encodeInitial(t, root), encodeInitial(t, file), encodeInitial(t, link),
	}); err != nil {
		t.Fatalf("initialize File referenced by reachable HardLink: %v", err)
	}

	if layer.root.children["valid-hard-link"] != layer.objects[linkID] {
		t.Fatal("valid HardLink was excluded with the File's invalid direct parent")
	}
	if _, protected := layer.protectedObjects[fileID]; !protected {
		t.Fatal("File with invalid direct parent was not protected")
	}
	if !layer.hasInitializationWarning(fileID) {
		t.Fatal("protected File did not produce an initialization warning")
	}
}

func TestInitializeProtectsDirectoryParentCyclesAndDescendants(t *testing.T) {
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	healthyDirID := testID("22345678-9abc-4def-8abc-1234567890ab")
	healthyFileID := testID("32345678-9abc-4def-8abc-1234567890ab")
	firstDirID := testID("42345678-9abc-4def-8abc-1234567890ab")
	secondDirID := testID("52345678-9abc-4def-8abc-1234567890ab")
	cycleChildID := testID("62345678-9abc-4def-8abc-1234567890ab")

	root := testHeader(objectKindDirectory, rootID, nil, nil, "")
	healthyDir := testHeader(objectKindDirectory, healthyDirID, &rootID, nil, "healthy")
	healthyFile := testHeader(objectKindFile, healthyFileID, &healthyDirID, nil, "visible")
	firstDir := testHeader(objectKindDirectory, firstDirID, &secondDirID, nil, "first")
	secondDir := testHeader(objectKindDirectory, secondDirID, &firstDirID, nil, "second")
	cycleChild := testHeader(objectKindFile, cycleChildID, &firstDirID, nil, "hidden")

	layer := &Orchestration{}
	if err := layer.initialize([]initialObject{
		encodeInitial(t, root), encodeInitial(t, healthyDir), encodeInitial(t, healthyFile),
		encodeInitial(t, firstDir), encodeInitial(t, secondDir), encodeInitial(t, cycleChild),
	}); err != nil {
		t.Fatalf("initialize cyclic directories: %v", err)
	}

	if layer.root.children["healthy"] != layer.objects[healthyDirID] {
		t.Fatal("valid Directory child was not retained")
	}
	if layer.objects[healthyDirID].children["visible"] != layer.objects[healthyFileID] {
		t.Fatal("valid descendant was not retained")
	}
	if _, exists := layer.root.children["first"]; exists {
		t.Fatal("cyclic Directory was exposed from root")
	}
	for _, id := range []shared.ObjectID{firstDirID, secondDirID, cycleChildID} {
		if _, protected := layer.protectedObjects[id]; !protected {
			t.Errorf("cyclic or unreachable Object %s was not protected", id)
		}
		if !layer.hasInitializationWarning(id) {
			t.Errorf("cyclic or unreachable Object %s did not produce a warning", id)
		}
		if _, queued := layer.deletionQueue[id]; queued {
			t.Errorf("cyclic or unreachable Object %s was queued for deletion", id)
		}
	}
}

func TestInitializeProtectsSelfParentDirectory(t *testing.T) {
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	selfParentID := testID("22345678-9abc-4def-8abc-1234567890ab")
	root := testHeader(objectKindDirectory, rootID, nil, nil, "")
	selfParent := testHeader(objectKindDirectory, selfParentID, &selfParentID, nil, "self")

	layer := &Orchestration{}
	if err := layer.initialize([]initialObject{encodeInitial(t, root), encodeInitial(t, selfParent)}); err != nil {
		t.Fatalf("initialize self-parent Directory: %v", err)
	}
	if _, protected := layer.protectedObjects[selfParentID]; !protected {
		t.Fatal("self-parent Directory was not protected")
	}
	if !layer.hasInitializationWarning(selfParentID) {
		t.Fatal("self-parent Directory did not produce an initialization warning")
	}
	if len(layer.root.children) != 0 {
		t.Fatalf("root children = %v, want empty", layer.root.children)
	}
}

func TestInitializeRejectsMissingOrMultipleRoots(t *testing.T) {
	rootID := testID("12345678-9abc-4def-8abc-1234567890ab")
	otherRootID := testID("22345678-9abc-4def-8abc-1234567890ab")
	tests := []struct {
		name    string
		objects []initialObject
	}{
		{name: "missing root"},
		{name: "multiple roots", objects: []initialObject{
			encodeInitial(t, testHeader(objectKindDirectory, rootID, nil, nil, "")),
			encodeInitial(t, testHeader(objectKindDirectory, otherRootID, nil, nil, "")),
		}},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			layer := &Orchestration{}
			if err := layer.initialize(tt.objects); !errors.Is(err, errInvalidNamespace) {
				t.Fatalf("got %v, want errInvalidNamespace", err)
			}
			if len(layer.objects) != 0 {
				t.Fatal("failed initialization replaced runtime state")
			}
		})
	}
}

func TestInitializeDoesNotReplaceStateOnFailure(t *testing.T) {
	existing := sampleHeader()
	layer := &Orchestration{headers: map[shared.ObjectID]header{existing.ObjectID: existing}}
	invalid := initialObject{objectID: existing.ObjectID, data: []byte{1, 2, 3}}
	if err := layer.initialize([]initialObject{invalid}); !errors.Is(err, errInvalidHeader) {
		t.Fatalf("got %v, want errInvalidHeader", err)
	}
	if len(layer.headers) != 1 || !reflect.DeepEqual(layer.headers[existing.ObjectID], existing) {
		t.Fatal("existing headers changed after initialization failure")
	}
}

func TestInitializeRejectsDuplicateObjectIDs(t *testing.T) {
	objectHeader := sampleHeader()
	data, err := objectHeader.MarshalBinary()
	if err != nil {
		t.Fatal(err)
	}
	initial := initialObject{objectID: objectHeader.ObjectID, data: data}
	layer := &Orchestration{}
	if err := layer.initialize([]initialObject{initial, initial}); !errors.Is(err, errInvalidHeader) {
		t.Fatalf("got %v, want errInvalidHeader", err)
	}
	if len(layer.headers) != 0 {
		t.Fatal("state should remain uninitialized after duplicate IDs")
	}
}
