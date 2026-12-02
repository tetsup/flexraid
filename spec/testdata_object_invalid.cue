package spec

// Expected to fail: HardLink requires both ParentID and TargetID.
namespace: #Namespace & {
	root: {
		formatVersion: 0
		deleted: false
		objectID: "11111111-1111-4111-8111-111111111111"
		kind: "Directory"
		name: ""
		mode: 493
		uid: 0
		gid: 0
		size: 0
		atimeUnixNano: 0
		mtimeUnixNano: 0
		ctimeUnixNano: 0
		layout: {mode: "Mirror", chunkSize: 4096, dataChunks: 2, parityChunks: 0}
	}
	objects: [{
		formatVersion: 0
		deleted: false
		objectID: "22222222-2222-4222-8222-222222222222"
		kind: "HardLink"
		name: "bad-link"
		parentID: "11111111-1111-4111-8111-111111111111"
		mode: 420
		uid: 0
		gid: 0
		size: 0
		atimeUnixNano: 0
		mtimeUnixNano: 0
		ctimeUnixNano: 0
		layout: {mode: "Mirror", chunkSize: 4096, dataChunks: 2, parityChunks: 0}
	}]
}
