package spec

// NamespaceObject is an active Object in the reconstructed Namespace.
// ObjectID is represented only by the key in #Namespace.objects.
// File content and Symlink target strings are logical payloads, not Namespace fields.
// NLink is derived from the Namespace and HardLink relationships, not stored here.
// [NamespaceObject]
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
	if kind == "Directory" && parentID == null {
		name: ""
	}
	if kind != "Directory" || parentID != null {
		name: #Name
	}
	if len(name) > 255 {
		name: _|_
	}
})

// [NamespaceObjects]
#NamespaceObjects: close({
	[=~#ObjectIDPattern]: #NamespaceObject
})

// StructuralIntegrity defines the required Namespace topology and naming rules.
// [StructuralIntegrity]
#StructuralIntegrity: {
	root:    #ObjectID
	objects: #NamespaceObjects

	// The declared root is a Directory with no parent.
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
		if object.parentID != null {
			objects: "\(id)": {name: string & !=""}
		}
	}

	// Every parent reference resolves to a Directory.
	_directoryIDs: close({
		for id, object in objects
		if object.kind == "Directory" {
			"\(id)": true
		}
	})
	for _, object in objects {
		if object.parentID != null {
			_directoryIDs: "\(object.parentID)": true
		}
	}

	// Every named Object's parent chain must terminate at the root, excluding cycles
	// and disconnected parent chains.
	for id, object in objects {
		if object.parentID != null {
			objects: "\(id)": {_parent: objects[object.parentID]}
		}
	}

	// Names are unique within a parent Directory.
	_nameIndex: {
		for id, object in objects
		if object.parentID != null {
			"\(object.parentID)/\(object.name)": id
		}
	}
}

// SemanticIntegrity defines Kind-specific Object attributes and references.
// [SemanticIntegrity]
#SemanticIntegrity: {
	root:    #ObjectID
	objects: #NamespaceObjects

	// The root identifier must designate a Directory, never a detached File.
	objects: "\(root)": {kind: "Directory"}

	_fileIDs: close({
		for id, object in objects
		if object.kind == "File" {
			"\(id)": true
		}
	})
	for _, object in objects {
		if object.kind == "HardLink" {
			_fileIDs: "\(object.targetID)": true
		}
	}
}

// Recoverability defines the conditions under which the active Namespace has
// an unambiguous recovery root and does not retain an unreferenced detached File.
// [Recoverability]
#Recoverability: {
	root:    #ObjectID
	objects: #NamespaceObjects

	_rootCandidates: close({
		for id, object in objects
		if object.kind == "Directory" && object.parentID == null {
			"\(id)": {name: ""}
		}
	})
	_rootCandidates: close({"\(root)": {name: ""}})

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
}

// NamespaceSpecification composes the three independent responsibility areas.
// [NamespaceSpecification]
#NamespaceSpecification: #StructuralIntegrity & #SemanticIntegrity & #Recoverability

// Keep the existing validation entry point as an alias to the composed specification.
// [NamespaceIntegrity]
#NamespaceIntegrity: #NamespaceSpecification
