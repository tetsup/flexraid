package io

import (
	"context"
	"io"
	"os"
	"path/filepath"
	"time"

	"github.com/tetsup/flexraid/pkg/storage"
)

// WriteRequest identifies the destination file and data to write.
type WriteRequest struct {
	Context context.Context
	Key     storage.FileKey
	Data    []byte
	Sync    bool
}

// WriteResponse reports the number of bytes written.
type WriteResponse struct {
	BytesWritten int
}

// Write creates a physical file without replacing an existing file.
func (layer *IO) Write(request WriteRequest) (response WriteResponse, err error) {
	started := operationStarted()
	defer func() {
		layer.recordOperation(OperationWrite, started, err, 0)
		logResult(layer.logger, "Write", err,
			"key", request.Key, "duration", time.Since(started),
			"bytes", response.BytesWritten)
	}()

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
	if err = os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return response, err
	}

	file, openErr := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o644)
	if openErr != nil {
		err = openErr
		return response, err
	}
	written, writeErr := file.Write(request.Data)
	response.BytesWritten = written
	if writeErr == nil && written != len(request.Data) {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil && request.Sync {
		writeErr = file.Sync()
	}
	if writeErr != nil {
		_ = file.Close()
		_ = os.Remove(path)
		err = writeErr
		return response, err
	}
	if closeErr := file.Close(); closeErr != nil {
		_ = os.Remove(path)
		err = closeErr
		return response, err
	}
	if request.Sync {
		if err = syncDirectory(filepath.Dir(path)); err != nil {
			return response, err
		}
	}
	return response, nil
}
