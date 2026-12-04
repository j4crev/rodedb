package rodedb

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
)

type ffiFuncs struct {
	open       func(cfgPtr *byte, cfgLen uintptr, errPtr **byte, errLen *uintptr) uintptr
	close      func(handle uintptr, errPtr **byte, errLen *uintptr) int32
	execDDL    func(handle uintptr, sqlPtr *byte, sqlLen uintptr, errPtr **byte, errLen *uintptr) int32
	query      func(handle uintptr, sqlPtr *byte, sqlLen uintptr, paramsPtr *byte, paramsLen uintptr, outPtr **byte, outLen *uintptr) int32
	txBegin    func(handle uintptr, shadow uint32, txIDOut *uint64, errPtr **byte, errLen *uintptr) int32
	txQuery    func(handle uintptr, txID uint64, sqlPtr *byte, sqlLen uintptr, paramsPtr *byte, paramsLen uintptr, outPtr **byte, outLen *uintptr) int32
	txCommit   func(handle uintptr, txID uint64, seqOut *uint64, errPtr **byte, errLen *uintptr) int32
	txRollback func(handle uintptr, txID uint64) int32
	checkpoint func(handle uintptr, seqOut *uint64, errPtr **byte, errLen *uintptr) int32
	stats      func(handle uintptr, outPtr **byte, outLen *uintptr) int32
	freeBuf    func(ptr *byte, length uintptr)
}

var (
	libMu  sync.Mutex
	libFFI *ffiFuncs
)

func sharedLibName() string {
	if runtime.GOOS == "darwin" {
		return "librodedb.dylib"
	}
	return "librodedb.so"
}

func candidateLibraryPaths(explicit string) []string {
	var paths []string
	if explicit != "" {
		paths = append(paths, explicit)
	}
	if env := os.Getenv("RODEDB_LIB_PATH"); env != "" {
		paths = append(paths, env)
	}
	name := sharedLibName()
	if exe, err := os.Executable(); err == nil {
		paths = append(paths, filepath.Join(filepath.Dir(exe), name))
	}
	if cwd, err := os.Getwd(); err == nil {
		paths = append(paths,
			filepath.Join(cwd, name),
			filepath.Join(cwd, "..", "..", "target", "release", name),
			filepath.Join(cwd, "..", "..", "target", "debug", name),
		)
	}
	// Fallback to dynamic loader search path (LD_LIBRARY_PATH / DYLD_LIBRARY_PATH / /usr/local/lib).
	paths = append(paths, name)
	return paths
}

func loadFFI(explicitPath string) (*ffiFuncs, error) {
	libMu.Lock()
	defer libMu.Unlock()
	if libFFI != nil {
		return libFFI, nil
	}

	var (
		libHandle uintptr
		lastErr   error
		tried     []string
	)
	for _, p := range candidateLibraryPaths(explicitPath) {
		tried = append(tried, p)
		h, err := purego.Dlopen(p, purego.RTLD_NOW|purego.RTLD_GLOBAL)
		if err == nil {
			libHandle = h
			break
		}
		lastErr = err
	}
	if libHandle == 0 {
		return nil, fmt.Errorf("failed to load %s (tried %v): %w — build with `cargo build --release -p rodedb-ffi` or set RODEDB_LIB_PATH", sharedLibName(), tried, lastErr)
	}

	f := &ffiFuncs{}
	purego.RegisterLibFunc(&f.open, libHandle, "rodedb_open")
	purego.RegisterLibFunc(&f.close, libHandle, "rodedb_close")
	purego.RegisterLibFunc(&f.execDDL, libHandle, "rodedb_exec_ddl")
	purego.RegisterLibFunc(&f.query, libHandle, "rodedb_query")
	purego.RegisterLibFunc(&f.txBegin, libHandle, "rodedb_tx_begin")
	purego.RegisterLibFunc(&f.txQuery, libHandle, "rodedb_tx_query")
	purego.RegisterLibFunc(&f.txCommit, libHandle, "rodedb_tx_commit")
	purego.RegisterLibFunc(&f.txRollback, libHandle, "rodedb_tx_rollback")
	purego.RegisterLibFunc(&f.checkpoint, libHandle, "rodedb_checkpoint")
	purego.RegisterLibFunc(&f.stats, libHandle, "rodedb_stats")
	purego.RegisterLibFunc(&f.freeBuf, libHandle, "rodedb_free_buf")

	libFFI = f
	return libFFI, nil
}

func bytesPtrLen(b []byte) (*byte, uintptr) {
	if len(b) == 0 {
		return nil, 0
	}
	return &b[0], uintptr(len(b))
}

func takeBuf(f *ffiFuncs, ptr *byte, length uintptr) []byte {
	if ptr == nil || length == 0 {
		if ptr != nil {
			f.freeBuf(ptr, length)
		}
		return nil
	}
	src := unsafe.Slice(ptr, int(length))
	dst := make([]byte, len(src))
	copy(dst, src)
	f.freeBuf(ptr, length)
	return dst
}
