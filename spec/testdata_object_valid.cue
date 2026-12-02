package spec

namespace: #Namespace & {
	root: {
		formatVersion: 0
		deleted: false
		objectID: "11111111-1111-4111-8111-111111111111"
		kind: "Directory"
		name: ""
		mode: 493
		uid: 1000
		gid: 1000
		size: 0
		atimeUnixNano: 1700000000000000000
		mtimeUnixNano: 1700000000000000000
		ctimeUnixNano: 1700000000000000000
		layout: {mode: "Mirror", chunkSize: 4096, dataChunks: 2, parityChunks: 0}
	}
	objects: [
		{
			formatVersion: 0
			deleted: false
			objectID: "22222222-2222-4222-8222-222222222222"
			kind: "File"
			name: "data.bin"
			parentID: "11111111-1111-4111-8111-111111111111"
			mode: 420
			uid: 1000
			gid: 1000
			size: 4096
			atimeUnixNano: 1700000000000000000
			mtimeUnixNano: 1700000000000000000
			ctimeUnixNano: 1700000000000000000
			layout: {mode: "Stripe", chunkSize: 1048576, dataChunks: 4, parityChunks: 1}
		},
		{
			formatVersion: 0
			deleted: false
			objectID: "33333333-3333-4333-8333-333333333333"
			kind: "Directory"
			name: "sub"
			parentID: "11111111-1111-4111-8111-111111111111"
			mode: 493
			uid: 1000
			gid: 1000
			size: 0
			atimeUnixNano: 1700000000000000000
			mtimeUnixNano: 1700000000000000000
			ctimeUnixNano: 1700000000000000000
			layout: {mode: "Mirror", chunkSize: 4096, dataChunks: 2, parityChunks: 0}
		},
		{
			formatVersion: 0
			deleted: false
			objectID: "44444444-4444-4444-8444-444444444444"
			kind: "Symlink"
			name: "latest"
			parentID: "33333333-3333-4333-8333-333333333333"
			mode: 511
			uid: 1000
			gid: 1000
			size: 8
			atimeUnixNano: 1700000000000000000
			mtimeUnixNano: 1700000000000000000
			ctimeUnixNano: 1700000000000000000
			layout: {mode: "Mirror", chunkSize: 4096, dataChunks: 2, parityChunks: 0}
		},
		{
			formatVersion: 0
			deleted: false
			objectID: "55555555-5555-4555-8555-555555555555"
			kind: "HardLink"
			name: "alias.bin"
			parentID: "11111111-1111-4111-8111-111111111111"
			targetID: "22222222-2222-4222-8222-222222222222"
			mode: 420
			uid: 1000
			gid: 1000
			size: 0
			atimeUnixNano: 1700000000000000000
			mtimeUnixNano: 1700000000000000000
			ctimeUnixNano: 1700000000000000000
			layout: {mode: "Stripe", chunkSize: 1048576, dataChunks: 4, parityChunks: 1}
		},
		{
			formatVersion: 0
			deleted: false
			objectID: "66666666-6666-4666-8666-666666666666"
			kind: "File"
			name: "detached.bin"
			mode: 384
			uid: 1000
			gid: 1000
			size: 12
			atimeUnixNano: 1700000000000000000
			mtimeUnixNano: 1700000000000000000
			ctimeUnixNano: 1700000000000000000
			layout: {mode: "Mirror", chunkSize: 4096, dataChunks: 2, parityChunks: 0}
		},
	]
}
