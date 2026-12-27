package io

import (
	"context"
	"errors"
	"time"

	"github.com/tetsup/flexraid/pkg/storage"
)

type ListChunksRequest struct {
	Context      context.Context
	MetadataOnly bool // Return only the encoded length prefix and file size.
	Callback     func(ScanEntry) error
}
type ListChunksResponse struct{ Entries int }

// ListChunks enumerates all physical chunk files without interpreting their contents.
func (layer *IO) ListChunks(request ListChunksRequest) (response ListChunksResponse, err error) {
	started := operationStarted()
	var readErrors uint64
	defer func() {
		layer.recordOperation(OperationListChunks, started, err, readErrors)
		logResult(layer.logger, "ListChunks", err, "duration", time.Since(started), "entries", response.Entries)
	}()
	if request.Callback == nil {
		return response, errors.New("list chunks callback is nil")
	}
	if request.Context == nil {
		err = errors.New("context is required")
		return response, err
	}
	if err = request.Context.Err(); err != nil {
		return response, err
	}
	layer.recordAccess()
	defer layer.recordAccess()
	response.Entries, err = layer.walkFiles(
		request.Context,
		func(storage.FileKey) bool { return true },
		request.Callback,
		func(key storage.FileKey) {
			readErrors++
			layer.recordReadErrorFile(OperationListChunks, key)
		},
		!request.MetadataOnly,
	)
	return response, err
}
