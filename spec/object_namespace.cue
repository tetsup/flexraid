package spec

// [ObjectIDPattern]
#ObjectIDPattern: "(?i)^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"

// [ObjectID]
#ObjectID: =~#ObjectIDPattern

// [Name]
#Name: string & !="" & !="." & !=".." & !~"[/\\x00]"

// [Layout]
#Layout: {
	mode:         "Mirror" | "Stripe"
	chunkSize:    int & >0
	dataChunks:   int & >0
	parityChunks: int & >=0

	if mode == "Mirror" {
		dataChunks:   int & >=2
		parityChunks: 0
	}
	if mode == "Stripe" {
		parityChunks: 1
	}
}

// [HeaderFields]
#HeaderFields: {
	formatVersion: 0
	deleted:       bool
	objectID:      #ObjectID
	name:          string
	if len(name) > 255 {name: _|_}
	mode:          int & >=0 & <=4095
	uid:           int & >=0 & <=4294967295
	gid:           int & >=0 & <=4294967295
	size:          int & >=0
	atimeUnixNano: int
	mtimeUnixNano: int
	ctimeUnixNano: int
	layout:        #Layout
	...
}

// [RootDirectory]
#RootDirectory: close(#HeaderFields & {
	kind: "Directory"
	name: ""
})

// [File]
#File: close(#HeaderFields & {
	kind:      "File"
	name:      #Name
	parentID?: #ObjectID | null
})

// [Directory]
#Directory: close(#HeaderFields & {
	kind:     "Directory"
	name:     #Name
	parentID: #ObjectID
})

// [Symlink]
#Symlink: close(#HeaderFields & {
	kind:     "Symlink"
	name:     #Name
	parentID: #ObjectID
})

// [HardLink]
#HardLink: close(#HeaderFields & {
	kind:     "HardLink"
	name:     #Name
	parentID: #ObjectID
	targetID: #ObjectID
	size:     0
})

// [Object]
#Object: #File | #Directory | #Symlink | #HardLink

// [Namespace]
#Namespace: close({
	root: #RootDirectory
	objects: [...#Object]
})

// TODO: 未確定 - ParentID / TargetID の参照先が存在し、ParentID が Directory、TargetID が File であることは
// Namespace 全体を対象にした参照整合性検証であり、単一 Object の Header スキーマだけでは確定できない。
// File の ParentID=nil は HardLink 経由のみで参照される detached File を許す。
// detached File も root Directory ではないため、通常の #Name 制約に従う。
// TODO: 未確定 - Symlink のリンク先文字列と File のデータ Stripe は Header 外の論理データである。
//       本スキーマはその実データ表現を定義せず、HardLink にデータ Stripe / payload フィールドを持たせない。
// TODO: 未確定 - Header の共通 Layout が Directory / Symlink / HardLink にも存在するが、各 Kind での意味・許容値の差は
//       現行 Header 検証で Kind 別に制約されていないため、共通 #Layout として扱う。
