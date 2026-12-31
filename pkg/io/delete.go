package io

import (
	"context"
	"errors"
	"os"
	"time"

	"github.com/tetsup/flexraid/pkg/storage"
)

// DeleteRequest identifies the physical file to remove.
type DeleteRequest struct {
	Context context.Context
	Key     storage.FileKey
}

// DeleteResponse reports whether the file was removed.
type DeleteResponse struct {
	Deleted bool
}

// Delete removes the physical file identified by the key.
func (layer *IO) Delete(request DeleteRequest) (response DeleteResponse, err error) {
	started := operationStarted()
	defer func() {
		layer.recordOperation(OperationDelete, started, err, 0)
		logResult(layer.logger, "Delete", err,
			"key", request.Key, "duration", time.Since(started),
			"deleted", response.Deleted)
	}()

	if request.Context == nil {
		err = errors.New("context is required")
		return response, err
	}
	if err = request.Context.Err(); err != nil {
		return response, err
	}
	path, pathErr := layer.filePath(request.Key)
	if pathErr != nil {
		err = pathErr
		return response, err
	}
	layer.recordAccess()
	defer layer.recordAccess()
	err = os.Remove(path)
	response.Deleted = err == nil
	if response.Deleted {
		_ = layer.refreshCapacity(context.Background())
	}
	return response, err
}
