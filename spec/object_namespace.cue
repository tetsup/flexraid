package spec

#ObjectIDPattern: "(?i)^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$"
#ObjectID:        =~#ObjectIDPattern

#Layout: {
	mode:         "Mirror" | "Stripe"
	chunkSize:    int & >=1 & <=4294967295
	dataChunks:   int & >=0 & <=65535
	parityChunks: int & >=0 & <=65535
}

#HeaderFields: {
	formatVersion: 0
	deleted:       bool
	objectID:      #ObjectID
	name:          string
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

#RootDirectory: close(#HeaderFields & {
	kind: "Directory"
	name: ""
})

#File: close(#HeaderFields & {
	kind:      "File"
	name:      string & !=""
	parentID?: #ObjectID | null
})

#Directory: close(#HeaderFields & {
	kind:     "Directory"
	name:     string & !=""
	parentID: #ObjectID
})

#Symlink: close(#HeaderFields & {
	kind:     "Symlink"
	name:     string & !=""
	parentID: #ObjectID
})

#HardLink: close(#HeaderFields & {
	kind:     "HardLink"
	name:     string & !=""
	parentID: #ObjectID
	targetID: #ObjectID
	size:     0
})

#Object: #File | #Directory | #Symlink | #HardLink

#Namespace: close({
	root: #RootDirectory
	objects: [...#Object]
})

// TODO: 未確定 - ParentID / TargetID の参照先が存在し、ParentID が Directory、TargetID が File であることは
// Namespace 全体を対象にした参照整合性検証であり、単一 Object の Header スキーマだけでは確定できない。
// TODO: 未確定 - File の ParentID=nil は HardLink 経由のみで参照される detached File を許す。
//       detached File の Name を保持するか空にするかは既存契約で固定されていないため、文字列制約を追加しない。
// TODO: 未確定 - Symlink のリンク先文字列と File のデータ Stripe は Header 外の論理データである。
//       本スキーマはその実データ表現を定義せず、HardLink にデータ Stripe / payload フィールドを持たせない。
// TODO: 未確定 - Header の共通 Layout が Directory / Symlink / HardLink にも存在するが、各 Kind での意味・許容値の差は
//       現行 Header 検証で Kind 別に制約されていないため、共通 #Layout として扱う。