package spec

#NamespaceObjectID: =~"(?i)^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"

// NamespaceObject is the Namespace projection of a persisted Header.
// ObjectID is represented only by the key in #Namespace.objects.
#NamespaceObject: {
	deleted:   bool
	kind:      "File" | "Directory" | "Symlink" | "HardLink"
	name:      string
	parentID:  #NamespaceObjectID | null
	targetID?: #NamespaceObjectID
}

#NamespaceObjects: close({
	[=~"(?i)^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"]: #NamespaceObject
})

// A normal Namespace has one root reference into the ObjectID-keyed map.
// Every non-root entry has a name; only Files may be detached from the tree.
#NamespaceIntegrity: {
	root:    #NamespaceObjectID
	objects: #NamespaceObjects

	// The root is stored once in objects and is the root Directory.
	objects: "\(root)": {
		deleted:  false
		kind:     "Directory"
		name:     ""
		parentID: null
	}

	for id, object in objects {
		if id != root {
			objects: "\(id)": {name: string & != ""}
			if object.kind != "File" {
				objects: "\(id)": {parentID: #NamespaceObjectID}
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
	for id, object in objects {
		if object.deleted == false && object.kind == "HardLink" {
			objects: "\(id)": {targetID: #NamespaceObjectID}
			objects: "\(object.targetID)": {
				deleted: false
				kind:    "File"
			}
		}
	}
}
