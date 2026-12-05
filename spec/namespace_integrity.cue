package spec

// NamespaceObject is the Namespace projection of a persisted Header.
// ObjectID is represented only by the key in #Namespace.objects.
#NamespaceObject: close({
	deleted: bool
	kind:    "File" | "Directory" | "Symlink" | "HardLink"
	name:    string
	parentID?: #ObjectID | null
	targetID?: #ObjectID
})

#NamespaceObjects: {
	[=~"(?i)^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"]: #NamespaceObject
}

// A normal Namespace has exactly one root reference into the ObjectID-keyed map.
// Every non-root namespace entry has a parent; detached Files are the exception.
#NamespaceIntegrity: close({
	root:    #ObjectID
	objects: #NamespaceObjects

	// The root is stored once in objects and is the unique root Directory.
	objects: "\(root)": {
		deleted:  false
		kind:     "Directory"
		name:     ""
		parentID: null
		targetID?: _|_
	}

	// Every non-root entry has a valid name. Only File may be detached.
	for id, object in objects {
		if id != root {
			objects: "\(id)": {
				name: string & != ""
			}
			if object.kind != "File" {
				objects: "\(id)": {parentID: #ObjectID}
			}
		}
	}

	// Parent references resolve to live Directory objects.
	for _, object in objects {
		if object.deleted == false && object.parentID != null {
			objects: "\(object.parentID)": {
				deleted: false
				kind:    "Directory"
			}
		}
	}

	// HardLinks resolve directly to live File objects.
	for _, object in objects {
		if object.deleted == false && object.kind == "HardLink" {
			objects: "\(object.targetID)": {
				deleted: false
				kind:    "File"
			}
		}
	}
})
