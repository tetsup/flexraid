package spec

#PublicAPISymbol: close({
	package: string & =~"^pkg/"
	name:    string & !=""
})

// [PublicAPISymbolInventory]
#PublicAPISymbolInventory: close({
	inventory: [...#PublicAPISymbol]

	let duplicateSymbols = [
		for i, left in inventory
		for j, right in inventory
		if i < j && left.package == right.package && left.name == right.name {true},
	]
	duplicateSymbolCount: len(duplicateSymbols)
	_uniqueSymbols:       true & (len(duplicateSymbols) == 0)
})

catalog: #PublicAPISymbolInventory
