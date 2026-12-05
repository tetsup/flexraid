package spec

// NamespaceObject is an active Object in the reconstructed Namespace.
// ObjectID is represented only by the key in #Namespace.objects.
// File content and Symlink target strings are logical payloads, not Namespace fields.
// NLink is derived from the Namespace and HardLink relationships, not stored here.
#NamespaceObject: close({
	kind:      "File" | "Directory" | "Symlink" | "HardLink"
	name:      string
	parentID:  #ObjectID | null
	targetID?: #ObjectID
	_parent?:  _

	if kind == "HardLink" {
		parentID: #ObjectID
		targetID: #ObjectID
	}
	if kind != "HardLink" {
		targetID?: _|_
	}
})

#NamespaceObjects: close({
	[=~#ObjectIDPattern]: #NamespaceObject
})

// Namespace contains only active Objects. Deleted Headers are outside this model.
// The root is the unique Directory with no parent.
#NamespaceIntegrity: {
	root:    #ObjectID
	objects: #NamespaceObjects

	// The declared root is the root Directory, not a detached File.
	objects: "\(root)": {
		kind:     "Directory"
		name:     ""
		parentID: null
	}

	// Only a File may be detached from the directory tree.
	for id, object in objects {
		if id != root && object.kind != "File" {
			objects: "\(id)": {parentID: #ObjectID}
		}

		// Namespace entries have non-empty names. Detached Files are not Namespace entries.
		if object.parentID != null {
			objects: "\(id)": {name: string & !=""}
		}
	}

	// Build closed indexes so references must resolve to existing Objects of the right Kind.
	_directoryIDs: close({
		for id, object in objects
		if object.kind == "Directory" {
			"\(id)": true
		}
	})
	_fileIDs: close({
		for id, object in objects
		if object.kind == "File" {
			"\(id)": true
		}
	})
	for _, object in objects {
		if object.parentID != null {
			_directoryIDs: "\(object.parentID)": true
		}
		if object.kind == "HardLink" {
			_fileIDs: "\(object.targetID)": true
		}
	}

	// Follow each parent reference through the map. A normal directory tree terminates at root;
	// a disconnected parent chain or cycle cannot satisfy this recursive structure.
	for id, object in objects {
		if object.parentID != null {
			objects: "\(id)": {_parent: objects[object.parentID]}
		}
	}

	// Exactly one root candidate exists, and it is the declared root.
	_rootCandidates: close({
		for id, object in objects
		if object.kind == "Directory" && object.parentID == null {
			"\(id)": {name: ""}
		}
	})
	_rootCandidates: close({"\(root)": {name: ""}})

	// A detached File is retained only when a HardLink references it.
	_detachedFileReferences: close({
		for _, object in objects
		if object.kind == "HardLink" {
			"\(object.targetID)": true
		}
	})
	for id, object in objects {
		if object.kind == "File" && object.parentID == null {
			_detachedFileReferences: "\(id)": true
		}
	}

	// Names are unique within a parent Directory, not across the whole Namespace.
	// This derived hidden index detects duplicate (ParentID, Name) pairs.
	_nameIndex: {
		for id, object in objects
		if object.parentID != null {
			"\(object.parentID)/\(object.name)": id
		}
	}
}

// TODO: Name component character restrictions are not encoded here yet.
// Creation rejects empty, ".", "..", slash, and NUL; Lookup differs on NUL, while
// startup reconstruction currently does not validate these components. AGENTS.md
// does not yet define one consistent persisted-Name contract.