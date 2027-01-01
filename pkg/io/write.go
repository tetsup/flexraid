package io

import (
	"context"
	"errors"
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
	// Sparse represents an all-zero file payload using only its logical length.
	Sparse bool
	// SparseTailOffset stores the prefix normally and represents the remaining
	// all-zero tail with file truncation instead of writing every zero byte.
	// Zero disables sparse-tail handling.
	SparseTailOffset int
	Sync             bool
	ReservationID    string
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

	if request.Context == nil {
		err = errors.New("context is required")
		return response, err
	}
	if err = request.Context.Err(); err != nil {
		return response, err
	}
	if request.SparseTailOffset < 0 {
		return response, os.ErrInvalid
	}
	path, pathErr := layer.filePath(request.Key)
	if pathErr != nil {
		err = pathErr
		return response, err
	}
	if err = layer.beginPhysicalWrite(request.ReservationID, uint64(len(request.Data))); err != nil {
		return response, err
	}
	physicalWriteAttempted := false
	defer func() {
		if physicalWriteAttempted {
			layer.completePhysicalWrite(request.ReservationID)
		} else if request.ReservationID != "" {
			layer.cancelPhysicalWrite(request.ReservationID)
		}
	}()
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
	physicalWriteAttempted = true
	writeData := request.Data
	if request.Sparse {
		writeData = nil
	} else if request.SparseTailOffset > 0 {
		if request.SparseTailOffset > len(request.Data) || !allZero(request.Data[request.SparseTailOffset:]) {
			_ = file.Close()
			_ = os.Remove(path)
			err = os.ErrInvalid
			return response, err
		}
		writeData = request.Data[:request.SparseTailOffset]
	}
	written, writeErr := file.Write(writeData)
	response.BytesWritten = written
	if writeErr == nil && written != len(writeData) {
		writeErr = io.ErrShortWrite
	}
	if writeErr == nil && (request.Sparse || request.SparseTailOffset > 0) {
		writeErr = file.Truncate(int64(len(request.Data)))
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

func allZero(data []byte) bool {
	for _, value := range data {
		if value != 0 {
			return false
		}
	}
	return true
}
