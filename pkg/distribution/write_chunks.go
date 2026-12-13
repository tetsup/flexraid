package distribution

import (
	"sync"

	physicalio "github.com/tetsup/flexraid/pkg/io"
)

type chunkWriteRequest struct {
	chunk   chunkNo
	ioIndex int
	request physicalio.WriteRequest
}

type chunkWriteResult struct {
	err error
}

func writeChunksConcurrently(requests []chunkWriteRequest, write func(chunkWriteRequest) error) []chunkWriteResult {
	results := make([]chunkWriteResult, len(requests))
	var workers sync.WaitGroup
	workers.Add(len(requests))
	for index := range requests {
		go func(index int) {
			defer workers.Done()
			results[index].err = write(requests[index])
		}(index)
	}
	workers.Wait()
	return results
}
