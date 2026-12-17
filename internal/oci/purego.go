package oci

import (
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"sync"
	"unsafe"

	"github.com/ebitengine/purego"
)

// Addresses of the OCI functions, resolved by Load.
var (
	fnOCIAttrGet                   uintptr
	fnOCIAttrSet                   uintptr
	fnOCIBindByName                uintptr
	fnOCIBindByPos                 uintptr
	fnOCIBreak                     uintptr
	fnOCIDateTimeConstruct         uintptr
	fnOCIDateTimeGetDate           uintptr
	fnOCIDateTimeGetTime           uintptr
	fnOCIDateTimeGetTimeZoneOffset uintptr
	fnOCIDefineByPos               uintptr
	fnOCIDescriptorAlloc           uintptr
	fnOCIDescriptorFree            uintptr
	fnOCIEnvCreate                 uintptr
	fnOCIEnvNlsCreate              uintptr
	fnOCIErrorGet                  uintptr
	fnOCIHandleAlloc               uintptr
	fnOCIHandleFree                uintptr
	fnOCIIntervalGetDaySecond      uintptr
	fnOCIIntervalGetYearMonth      uintptr
	fnOCILobCharSetForm            uintptr
	fnOCILobCreateTemporary        uintptr
	fnOCILobGetLength2             uintptr
	fnOCILobRead2                  uintptr
	fnOCILobWrite2                 uintptr
	fnOCILogoff                    uintptr
	fnOCILogon                     uintptr
	fnOCINlsCharSetNameToId        uintptr
	fnOCIParamGet                  uintptr
	fnOCIPing                      uintptr
	fnOCIRowidToChar               uintptr
	fnOCIServerAttach              uintptr
	fnOCIServerDetach              uintptr
	fnOCISessionBegin              uintptr
	fnOCISessionEnd                uintptr
	fnOCIStmtExecute               uintptr
	fnOCIStmtFetch2                uintptr
	fnOCIStmtPrepare2              uintptr
	fnOCIStmtRelease               uintptr
	fnOCITransCommit               uintptr
	fnOCITransRollback             uintptr
	fnOCITransStart                uintptr

	fnMalloc uintptr
	fnFree   uintptr
)

var ociFuncs = []struct {
	fptr *uintptr
	name string
}{
	{&fnOCIAttrGet, "OCIAttrGet"},
	{&fnOCIAttrSet, "OCIAttrSet"},
	{&fnOCIBindByName, "OCIBindByName"},
	{&fnOCIBindByPos, "OCIBindByPos"},
	{&fnOCIBreak, "OCIBreak"},
	{&fnOCIDateTimeConstruct, "OCIDateTimeConstruct"},
	{&fnOCIDateTimeGetDate, "OCIDateTimeGetDate"},
	{&fnOCIDateTimeGetTime, "OCIDateTimeGetTime"},
	{&fnOCIDateTimeGetTimeZoneOffset, "OCIDateTimeGetTimeZoneOffset"},
	{&fnOCIDefineByPos, "OCIDefineByPos"},
	{&fnOCIDescriptorAlloc, "OCIDescriptorAlloc"},
	{&fnOCIDescriptorFree, "OCIDescriptorFree"},
	{&fnOCIEnvCreate, "OCIEnvCreate"},
	{&fnOCIEnvNlsCreate, "OCIEnvNlsCreate"},
	{&fnOCIErrorGet, "OCIErrorGet"},
	{&fnOCIHandleAlloc, "OCIHandleAlloc"},
	{&fnOCIHandleFree, "OCIHandleFree"},
	{&fnOCIIntervalGetDaySecond, "OCIIntervalGetDaySecond"},
	{&fnOCIIntervalGetYearMonth, "OCIIntervalGetYearMonth"},
	{&fnOCILobCharSetForm, "OCILobCharSetForm"},
	{&fnOCILobCreateTemporary, "OCILobCreateTemporary"},
	{&fnOCILobGetLength2, "OCILobGetLength2"},
	{&fnOCILobRead2, "OCILobRead2"},
	{&fnOCILobWrite2, "OCILobWrite2"},
	{&fnOCILogoff, "OCILogoff"},
	{&fnOCILogon, "OCILogon"},
	{&fnOCINlsCharSetNameToId, "OCINlsCharSetNameToId"},
	{&fnOCIParamGet, "OCIParamGet"},
	{&fnOCIPing, "OCIPing"},
	{&fnOCIRowidToChar, "OCIRowidToChar"},
	{&fnOCIServerAttach, "OCIServerAttach"},
	{&fnOCIServerDetach, "OCIServerDetach"},
	{&fnOCISessionBegin, "OCISessionBegin"},
	{&fnOCISessionEnd, "OCISessionEnd"},
	{&fnOCIStmtExecute, "OCIStmtExecute"},
	{&fnOCIStmtFetch2, "OCIStmtFetch2"},
	{&fnOCIStmtPrepare2, "OCIStmtPrepare2"},
	{&fnOCIStmtRelease, "OCIStmtRelease"},
	{&fnOCITransCommit, "OCITransCommit"},
	{&fnOCITransRollback, "OCITransRollback"},
	{&fnOCITransStart, "OCITransStart"},
}

var (
	loadOnce sync.Once
	loadErr  error
)

// Load opens the OCI shared library and binds the functions used by go-oci8.
// It is safe to call more than once; only the first call does any work.
//
// If GO_OCI8_LIBRARY is set, only that path is tried. Otherwise the library
// is looked up in $ORACLE_HOME/lib ($ORACLE_HOME and $ORACLE_HOME/bin on
// Windows), then in the system search path (LD_LIBRARY_PATH, DYLD_LIBRARY_PATH,
// PATH, ...).
func Load() error {
	loadOnce.Do(func() {
		loadErr = load()
	})
	return loadErr
}

func load() error {
	libc, err := openLibc()
	if err != nil {
		return fmt.Errorf("oci8: cannot load C library: %w", err)
	}
	if fnMalloc, err = findSymbol(libc, "malloc"); err != nil {
		return fmt.Errorf("oci8: cannot find malloc: %w", err)
	}
	if fnFree, err = findSymbol(libc, "free"); err != nil {
		return fmt.Errorf("oci8: cannot find free: %w", err)
	}

	var candidates []string
	if p := os.Getenv("GO_OCI8_LIBRARY"); p != "" {
		candidates = append(candidates, p)
	} else {
		if home := os.Getenv("ORACLE_HOME"); home != "" {
			for _, name := range libraryNames {
				if runtime.GOOS == "windows" {
					candidates = append(candidates, filepath.Join(home, name), filepath.Join(home, "bin", name))
				} else {
					candidates = append(candidates, filepath.Join(home, "lib", name))
				}
			}
		}
		candidates = append(candidates, libraryNames...)
	}

	var lib uintptr
	var errs []error
	for _, name := range candidates {
		lib, err = openLibrary(name)
		if err == nil {
			break
		}
		errs = append(errs, err)
	}
	if lib == 0 {
		return fmt.Errorf("oci8: cannot load OCI library (set GO_OCI8_LIBRARY or install Oracle Instant Client): %v", errs)
	}

	for _, f := range ociFuncs {
		if *f.fptr, err = findSymbol(lib, f.name); err != nil {
			return fmt.Errorf("oci8: OCI library has no %s: %w", f.name, err)
		}
	}
	return nil
}

// Malloc allocates C memory.
func Malloc(size uintptr) unsafe.Pointer {
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = size
	r, _, _ := purego.SyscallN(fnMalloc, a[:1]...)
	argsPool.Put(a)
	return *(*unsafe.Pointer)(unsafe.Pointer(&r))
}

// Free frees C memory.
func Free(p unsafe.Pointer) {
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(p)
	purego.SyscallN(fnFree, a[:1]...)
	argsPool.Put(a)
}

// The wrappers below call into the OCI library through purego.SyscallN,
// which avoids the reflection (and per-call allocations) of RegisterFunc.
//
// Arguments are passed in a pooled array rather than as a variadic list:
// SyscallN's variadic slice escapes, so building it at each call would
// allocate. Because the uintptr conversions are then no longer inside the
// SyscallN call expression, its //go:uintptrescapes does not apply, and the
// wrappers do its two jobs themselves:
//   - escape moves every Go object passed by pointer to the heap, so a stack
//     copy between the conversion and the call cannot move it;
//   - runtime.KeepAlive keeps it alive until the C function has returned.

// maxArgs is the largest number of arguments of a wrapped OCI function.
const maxArgs = 15

var argsPool = sync.Pool{New: func() any { return new([maxArgs]uintptr) }}

// escapeSink is never written; escape only needs its parameter to be seen
// as flowing to the heap by escape analysis.
var escapeSink struct {
	enabled bool
	p       unsafe.Pointer
}

// escape forces p, and so the Go object it points to, onto the heap.
func escape(p unsafe.Pointer) {
	if escapeSink.enabled {
		escapeSink.p = p
	}
}

func OCIAttrGet(trgthndlp unsafe.Pointer, trghndltyp Ub4, attributep unsafe.Pointer, sizep *Ub4, attrtype Ub4, errhp *OCIError) Sword {
	escape(trgthndlp)
	escape(attributep)
	escape(unsafe.Pointer(sizep))
	escape(unsafe.Pointer(errhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(trgthndlp)
	a[1] = uintptr(trghndltyp)
	a[2] = uintptr(attributep)
	a[3] = uintptr(unsafe.Pointer(sizep))
	a[4] = uintptr(attrtype)
	a[5] = uintptr(unsafe.Pointer(errhp))
	r, _, _ := purego.SyscallN(fnOCIAttrGet, a[:6]...)
	argsPool.Put(a)
	runtime.KeepAlive(trgthndlp)
	runtime.KeepAlive(attributep)
	runtime.KeepAlive(sizep)
	runtime.KeepAlive(errhp)
	return Sword(r)
}

func OCIAttrSet(trgthndlp unsafe.Pointer, trghndltyp Ub4, attributep unsafe.Pointer, size Ub4, attrtype Ub4, errhp *OCIError) Sword {
	escape(trgthndlp)
	escape(attributep)
	escape(unsafe.Pointer(errhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(trgthndlp)
	a[1] = uintptr(trghndltyp)
	a[2] = uintptr(attributep)
	a[3] = uintptr(size)
	a[4] = uintptr(attrtype)
	a[5] = uintptr(unsafe.Pointer(errhp))
	r, _, _ := purego.SyscallN(fnOCIAttrSet, a[:6]...)
	argsPool.Put(a)
	runtime.KeepAlive(trgthndlp)
	runtime.KeepAlive(attributep)
	runtime.KeepAlive(errhp)
	return Sword(r)
}

func OCIBindByName(stmtp *OCIStmt, bindp **OCIBind, errhp *OCIError, placeholder *OraText, placehLen Sb4, valuep unsafe.Pointer, valueSz Sb4, dty Ub2, indp unsafe.Pointer, alenp *Ub2, rcodep *Ub2, maxarrLen Ub4, curelep *Ub4, mode Ub4) Sword {
	escape(unsafe.Pointer(stmtp))
	escape(unsafe.Pointer(bindp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(placeholder))
	escape(valuep)
	escape(indp)
	escape(unsafe.Pointer(alenp))
	escape(unsafe.Pointer(rcodep))
	escape(unsafe.Pointer(curelep))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(stmtp))
	a[1] = uintptr(unsafe.Pointer(bindp))
	a[2] = uintptr(unsafe.Pointer(errhp))
	a[3] = uintptr(unsafe.Pointer(placeholder))
	a[4] = uintptr(placehLen)
	a[5] = uintptr(valuep)
	a[6] = uintptr(valueSz)
	a[7] = uintptr(dty)
	a[8] = uintptr(indp)
	a[9] = uintptr(unsafe.Pointer(alenp))
	a[10] = uintptr(unsafe.Pointer(rcodep))
	a[11] = uintptr(maxarrLen)
	a[12] = uintptr(unsafe.Pointer(curelep))
	a[13] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCIBindByName, a[:14]...)
	argsPool.Put(a)
	runtime.KeepAlive(stmtp)
	runtime.KeepAlive(bindp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(placeholder)
	runtime.KeepAlive(valuep)
	runtime.KeepAlive(indp)
	runtime.KeepAlive(alenp)
	runtime.KeepAlive(rcodep)
	runtime.KeepAlive(curelep)
	return Sword(r)
}

func OCIBindByPos(stmtp *OCIStmt, bindp **OCIBind, errhp *OCIError, position Ub4, valuep unsafe.Pointer, valueSz Sb4, dty Ub2, indp unsafe.Pointer, alenp *Ub2, rcodep *Ub2, maxarrLen Ub4, curelep *Ub4, mode Ub4) Sword {
	escape(unsafe.Pointer(stmtp))
	escape(unsafe.Pointer(bindp))
	escape(unsafe.Pointer(errhp))
	escape(valuep)
	escape(indp)
	escape(unsafe.Pointer(alenp))
	escape(unsafe.Pointer(rcodep))
	escape(unsafe.Pointer(curelep))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(stmtp))
	a[1] = uintptr(unsafe.Pointer(bindp))
	a[2] = uintptr(unsafe.Pointer(errhp))
	a[3] = uintptr(position)
	a[4] = uintptr(valuep)
	a[5] = uintptr(valueSz)
	a[6] = uintptr(dty)
	a[7] = uintptr(indp)
	a[8] = uintptr(unsafe.Pointer(alenp))
	a[9] = uintptr(unsafe.Pointer(rcodep))
	a[10] = uintptr(maxarrLen)
	a[11] = uintptr(unsafe.Pointer(curelep))
	a[12] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCIBindByPos, a[:13]...)
	argsPool.Put(a)
	runtime.KeepAlive(stmtp)
	runtime.KeepAlive(bindp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(valuep)
	runtime.KeepAlive(indp)
	runtime.KeepAlive(alenp)
	runtime.KeepAlive(rcodep)
	runtime.KeepAlive(curelep)
	return Sword(r)
}

func OCIBreak(hndlp unsafe.Pointer, errhp *OCIError) Sword {
	escape(hndlp)
	escape(unsafe.Pointer(errhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(hndlp)
	a[1] = uintptr(unsafe.Pointer(errhp))
	r, _, _ := purego.SyscallN(fnOCIBreak, a[:2]...)
	argsPool.Put(a)
	runtime.KeepAlive(hndlp)
	runtime.KeepAlive(errhp)
	return Sword(r)
}

func OCIDateTimeConstruct(hndl unsafe.Pointer, err *OCIError, datetime *OCIDateTime, yr Sb2, mnth, dy, hr, mm, ss Ub1, fsec Ub4, timezone *OraText, timezoneLength uintptr) Sword {
	escape(hndl)
	escape(unsafe.Pointer(err))
	escape(unsafe.Pointer(datetime))
	escape(unsafe.Pointer(timezone))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(hndl)
	a[1] = uintptr(unsafe.Pointer(err))
	a[2] = uintptr(unsafe.Pointer(datetime))
	a[3] = uintptr(yr)
	a[4] = uintptr(mnth)
	a[5] = uintptr(dy)
	a[6] = uintptr(hr)
	a[7] = uintptr(mm)
	a[8] = uintptr(ss)
	a[9] = uintptr(fsec)
	a[10] = uintptr(unsafe.Pointer(timezone))
	a[11] = uintptr(timezoneLength)
	r, _, _ := purego.SyscallN(fnOCIDateTimeConstruct, a[:12]...)
	argsPool.Put(a)
	runtime.KeepAlive(hndl)
	runtime.KeepAlive(err)
	runtime.KeepAlive(datetime)
	runtime.KeepAlive(timezone)
	return Sword(r)
}

func OCIDateTimeGetDate(hndl unsafe.Pointer, err *OCIError, date *OCIDateTime, yr *Sb2, mnth, dy *Ub1) Sword {
	escape(hndl)
	escape(unsafe.Pointer(err))
	escape(unsafe.Pointer(date))
	escape(unsafe.Pointer(yr))
	escape(unsafe.Pointer(mnth))
	escape(unsafe.Pointer(dy))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(hndl)
	a[1] = uintptr(unsafe.Pointer(err))
	a[2] = uintptr(unsafe.Pointer(date))
	a[3] = uintptr(unsafe.Pointer(yr))
	a[4] = uintptr(unsafe.Pointer(mnth))
	a[5] = uintptr(unsafe.Pointer(dy))
	r, _, _ := purego.SyscallN(fnOCIDateTimeGetDate, a[:6]...)
	argsPool.Put(a)
	runtime.KeepAlive(hndl)
	runtime.KeepAlive(err)
	runtime.KeepAlive(date)
	runtime.KeepAlive(yr)
	runtime.KeepAlive(mnth)
	runtime.KeepAlive(dy)
	return Sword(r)
}

func OCIDateTimeGetTime(hndl unsafe.Pointer, err *OCIError, datetime *OCIDateTime, hr, mm, ss *Ub1, fsec *Ub4) Sword {
	escape(hndl)
	escape(unsafe.Pointer(err))
	escape(unsafe.Pointer(datetime))
	escape(unsafe.Pointer(hr))
	escape(unsafe.Pointer(mm))
	escape(unsafe.Pointer(ss))
	escape(unsafe.Pointer(fsec))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(hndl)
	a[1] = uintptr(unsafe.Pointer(err))
	a[2] = uintptr(unsafe.Pointer(datetime))
	a[3] = uintptr(unsafe.Pointer(hr))
	a[4] = uintptr(unsafe.Pointer(mm))
	a[5] = uintptr(unsafe.Pointer(ss))
	a[6] = uintptr(unsafe.Pointer(fsec))
	r, _, _ := purego.SyscallN(fnOCIDateTimeGetTime, a[:7]...)
	argsPool.Put(a)
	runtime.KeepAlive(hndl)
	runtime.KeepAlive(err)
	runtime.KeepAlive(datetime)
	runtime.KeepAlive(hr)
	runtime.KeepAlive(mm)
	runtime.KeepAlive(ss)
	runtime.KeepAlive(fsec)
	return Sword(r)
}

func OCIDateTimeGetTimeZoneOffset(hndl unsafe.Pointer, err *OCIError, datetime *OCIDateTime, hr, mm *Sb1) Sword {
	escape(hndl)
	escape(unsafe.Pointer(err))
	escape(unsafe.Pointer(datetime))
	escape(unsafe.Pointer(hr))
	escape(unsafe.Pointer(mm))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(hndl)
	a[1] = uintptr(unsafe.Pointer(err))
	a[2] = uintptr(unsafe.Pointer(datetime))
	a[3] = uintptr(unsafe.Pointer(hr))
	a[4] = uintptr(unsafe.Pointer(mm))
	r, _, _ := purego.SyscallN(fnOCIDateTimeGetTimeZoneOffset, a[:5]...)
	argsPool.Put(a)
	runtime.KeepAlive(hndl)
	runtime.KeepAlive(err)
	runtime.KeepAlive(datetime)
	runtime.KeepAlive(hr)
	runtime.KeepAlive(mm)
	return Sword(r)
}

func OCIDefineByPos(stmtp *OCIStmt, defnp **OCIDefine, errhp *OCIError, position Ub4, valuep unsafe.Pointer, valueSz Sb4, dty Ub2, indp unsafe.Pointer, rlenp *Ub2, rcodep *Ub2, mode Ub4) Sword {
	escape(unsafe.Pointer(stmtp))
	escape(unsafe.Pointer(defnp))
	escape(unsafe.Pointer(errhp))
	escape(valuep)
	escape(indp)
	escape(unsafe.Pointer(rlenp))
	escape(unsafe.Pointer(rcodep))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(stmtp))
	a[1] = uintptr(unsafe.Pointer(defnp))
	a[2] = uintptr(unsafe.Pointer(errhp))
	a[3] = uintptr(position)
	a[4] = uintptr(valuep)
	a[5] = uintptr(valueSz)
	a[6] = uintptr(dty)
	a[7] = uintptr(indp)
	a[8] = uintptr(unsafe.Pointer(rlenp))
	a[9] = uintptr(unsafe.Pointer(rcodep))
	a[10] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCIDefineByPos, a[:11]...)
	argsPool.Put(a)
	runtime.KeepAlive(stmtp)
	runtime.KeepAlive(defnp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(valuep)
	runtime.KeepAlive(indp)
	runtime.KeepAlive(rlenp)
	runtime.KeepAlive(rcodep)
	return Sword(r)
}

func OCIDescriptorAlloc(parenth unsafe.Pointer, descpp *unsafe.Pointer, typ Ub4, xtramemSz uintptr, usrmempp *unsafe.Pointer) Sword {
	escape(parenth)
	escape(unsafe.Pointer(descpp))
	escape(unsafe.Pointer(usrmempp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(parenth)
	a[1] = uintptr(unsafe.Pointer(descpp))
	a[2] = uintptr(typ)
	a[3] = uintptr(xtramemSz)
	a[4] = uintptr(unsafe.Pointer(usrmempp))
	r, _, _ := purego.SyscallN(fnOCIDescriptorAlloc, a[:5]...)
	argsPool.Put(a)
	runtime.KeepAlive(parenth)
	runtime.KeepAlive(descpp)
	runtime.KeepAlive(usrmempp)
	return Sword(r)
}

func OCIDescriptorFree(descp unsafe.Pointer, typ Ub4) Sword {
	escape(descp)
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(descp)
	a[1] = uintptr(typ)
	r, _, _ := purego.SyscallN(fnOCIDescriptorFree, a[:2]...)
	argsPool.Put(a)
	runtime.KeepAlive(descp)
	return Sword(r)
}

func OCIEnvCreate(envp **OCIEnv, mode Ub4, ctxp, malocfp, ralocfp, mfreefp unsafe.Pointer, xtramemSz uintptr, usrmempp *unsafe.Pointer) Sword {
	escape(unsafe.Pointer(envp))
	escape(ctxp)
	escape(malocfp)
	escape(ralocfp)
	escape(mfreefp)
	escape(unsafe.Pointer(usrmempp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(envp))
	a[1] = uintptr(mode)
	a[2] = uintptr(ctxp)
	a[3] = uintptr(malocfp)
	a[4] = uintptr(ralocfp)
	a[5] = uintptr(mfreefp)
	a[6] = uintptr(xtramemSz)
	a[7] = uintptr(unsafe.Pointer(usrmempp))
	r, _, _ := purego.SyscallN(fnOCIEnvCreate, a[:8]...)
	argsPool.Put(a)
	runtime.KeepAlive(envp)
	runtime.KeepAlive(ctxp)
	runtime.KeepAlive(malocfp)
	runtime.KeepAlive(ralocfp)
	runtime.KeepAlive(mfreefp)
	runtime.KeepAlive(usrmempp)
	return Sword(r)
}

func OCIEnvNlsCreate(envp **OCIEnv, mode Ub4, ctxp, malocfp, ralocfp, mfreefp unsafe.Pointer, xtramemSz uintptr, usrmempp *unsafe.Pointer, charset, ncharset Ub2) Sword {
	escape(unsafe.Pointer(envp))
	escape(ctxp)
	escape(malocfp)
	escape(ralocfp)
	escape(mfreefp)
	escape(unsafe.Pointer(usrmempp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(envp))
	a[1] = uintptr(mode)
	a[2] = uintptr(ctxp)
	a[3] = uintptr(malocfp)
	a[4] = uintptr(ralocfp)
	a[5] = uintptr(mfreefp)
	a[6] = uintptr(xtramemSz)
	a[7] = uintptr(unsafe.Pointer(usrmempp))
	a[8] = uintptr(charset)
	a[9] = uintptr(ncharset)
	r, _, _ := purego.SyscallN(fnOCIEnvNlsCreate, a[:10]...)
	argsPool.Put(a)
	runtime.KeepAlive(envp)
	runtime.KeepAlive(ctxp)
	runtime.KeepAlive(malocfp)
	runtime.KeepAlive(ralocfp)
	runtime.KeepAlive(mfreefp)
	runtime.KeepAlive(usrmempp)
	return Sword(r)
}

func OCIErrorGet(hndlp unsafe.Pointer, recordno Ub4, sqlstate *OraText, errcodep *Sb4, bufp *OraText, bufsiz Ub4, typ Ub4) Sword {
	escape(hndlp)
	escape(unsafe.Pointer(sqlstate))
	escape(unsafe.Pointer(errcodep))
	escape(unsafe.Pointer(bufp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(hndlp)
	a[1] = uintptr(recordno)
	a[2] = uintptr(unsafe.Pointer(sqlstate))
	a[3] = uintptr(unsafe.Pointer(errcodep))
	a[4] = uintptr(unsafe.Pointer(bufp))
	a[5] = uintptr(bufsiz)
	a[6] = uintptr(typ)
	r, _, _ := purego.SyscallN(fnOCIErrorGet, a[:7]...)
	argsPool.Put(a)
	runtime.KeepAlive(hndlp)
	runtime.KeepAlive(sqlstate)
	runtime.KeepAlive(errcodep)
	runtime.KeepAlive(bufp)
	return Sword(r)
}

func OCIHandleAlloc(parenth unsafe.Pointer, hndlpp *unsafe.Pointer, typ Ub4, xtramemSz uintptr, usrmempp *unsafe.Pointer) Sword {
	escape(parenth)
	escape(unsafe.Pointer(hndlpp))
	escape(unsafe.Pointer(usrmempp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(parenth)
	a[1] = uintptr(unsafe.Pointer(hndlpp))
	a[2] = uintptr(typ)
	a[3] = uintptr(xtramemSz)
	a[4] = uintptr(unsafe.Pointer(usrmempp))
	r, _, _ := purego.SyscallN(fnOCIHandleAlloc, a[:5]...)
	argsPool.Put(a)
	runtime.KeepAlive(parenth)
	runtime.KeepAlive(hndlpp)
	runtime.KeepAlive(usrmempp)
	return Sword(r)
}

func OCIHandleFree(hndlp unsafe.Pointer, typ Ub4) Sword {
	escape(hndlp)
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(hndlp)
	a[1] = uintptr(typ)
	r, _, _ := purego.SyscallN(fnOCIHandleFree, a[:2]...)
	argsPool.Put(a)
	runtime.KeepAlive(hndlp)
	return Sword(r)
}

func OCIIntervalGetDaySecond(hndl unsafe.Pointer, err *OCIError, dy, hr, mm, ss, fsec *Sb4, result *OCIInterval) Sword {
	escape(hndl)
	escape(unsafe.Pointer(err))
	escape(unsafe.Pointer(dy))
	escape(unsafe.Pointer(hr))
	escape(unsafe.Pointer(mm))
	escape(unsafe.Pointer(ss))
	escape(unsafe.Pointer(fsec))
	escape(unsafe.Pointer(result))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(hndl)
	a[1] = uintptr(unsafe.Pointer(err))
	a[2] = uintptr(unsafe.Pointer(dy))
	a[3] = uintptr(unsafe.Pointer(hr))
	a[4] = uintptr(unsafe.Pointer(mm))
	a[5] = uintptr(unsafe.Pointer(ss))
	a[6] = uintptr(unsafe.Pointer(fsec))
	a[7] = uintptr(unsafe.Pointer(result))
	r, _, _ := purego.SyscallN(fnOCIIntervalGetDaySecond, a[:8]...)
	argsPool.Put(a)
	runtime.KeepAlive(hndl)
	runtime.KeepAlive(err)
	runtime.KeepAlive(dy)
	runtime.KeepAlive(hr)
	runtime.KeepAlive(mm)
	runtime.KeepAlive(ss)
	runtime.KeepAlive(fsec)
	runtime.KeepAlive(result)
	return Sword(r)
}

func OCIIntervalGetYearMonth(hndl unsafe.Pointer, err *OCIError, yr, mnth *Sb4, result *OCIInterval) Sword {
	escape(hndl)
	escape(unsafe.Pointer(err))
	escape(unsafe.Pointer(yr))
	escape(unsafe.Pointer(mnth))
	escape(unsafe.Pointer(result))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(hndl)
	a[1] = uintptr(unsafe.Pointer(err))
	a[2] = uintptr(unsafe.Pointer(yr))
	a[3] = uintptr(unsafe.Pointer(mnth))
	a[4] = uintptr(unsafe.Pointer(result))
	r, _, _ := purego.SyscallN(fnOCIIntervalGetYearMonth, a[:5]...)
	argsPool.Put(a)
	runtime.KeepAlive(hndl)
	runtime.KeepAlive(err)
	runtime.KeepAlive(yr)
	runtime.KeepAlive(mnth)
	runtime.KeepAlive(result)
	return Sword(r)
}

func OCILobCharSetForm(envhp *OCIEnv, errhp *OCIError, locp *OCILobLocator, csfrm *Ub1) Sword {
	escape(unsafe.Pointer(envhp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(locp))
	escape(unsafe.Pointer(csfrm))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(envhp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(unsafe.Pointer(locp))
	a[3] = uintptr(unsafe.Pointer(csfrm))
	r, _, _ := purego.SyscallN(fnOCILobCharSetForm, a[:4]...)
	argsPool.Put(a)
	runtime.KeepAlive(envhp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(locp)
	runtime.KeepAlive(csfrm)
	return Sword(r)
}

func OCILobCreateTemporary(svchp *OCISvcCtx, errhp *OCIError, locp *OCILobLocator, csid Ub2, csfrm Ub1, lobtype Ub1, cache Boolean, duration Ub2) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(locp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(unsafe.Pointer(locp))
	a[3] = uintptr(csid)
	a[4] = uintptr(csfrm)
	a[5] = uintptr(lobtype)
	a[6] = uintptr(cache)
	a[7] = uintptr(duration)
	r, _, _ := purego.SyscallN(fnOCILobCreateTemporary, a[:8]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(locp)
	return Sword(r)
}

func OCILobGetLength2(svchp *OCISvcCtx, errhp *OCIError, locp *OCILobLocator, lenp *Oraub8) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(locp))
	escape(unsafe.Pointer(lenp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(unsafe.Pointer(locp))
	a[3] = uintptr(unsafe.Pointer(lenp))
	r, _, _ := purego.SyscallN(fnOCILobGetLength2, a[:4]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(locp)
	runtime.KeepAlive(lenp)
	return Sword(r)
}

func OCILobRead2(svchp *OCISvcCtx, errhp *OCIError, locp *OCILobLocator, byteAmtp, charAmtp *Oraub8, offset Oraub8, bufp unsafe.Pointer, bufl Oraub8, piece Ub1, ctxp unsafe.Pointer, cbfp unsafe.Pointer, csid Ub2, csfrm Ub1) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(locp))
	escape(unsafe.Pointer(byteAmtp))
	escape(unsafe.Pointer(charAmtp))
	escape(bufp)
	escape(ctxp)
	escape(cbfp)
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(unsafe.Pointer(locp))
	a[3] = uintptr(unsafe.Pointer(byteAmtp))
	a[4] = uintptr(unsafe.Pointer(charAmtp))
	a[5] = uintptr(offset)
	a[6] = uintptr(bufp)
	a[7] = uintptr(bufl)
	a[8] = uintptr(piece)
	a[9] = uintptr(ctxp)
	a[10] = uintptr(cbfp)
	a[11] = uintptr(csid)
	a[12] = uintptr(csfrm)
	r, _, _ := purego.SyscallN(fnOCILobRead2, a[:13]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(locp)
	runtime.KeepAlive(byteAmtp)
	runtime.KeepAlive(charAmtp)
	runtime.KeepAlive(bufp)
	runtime.KeepAlive(ctxp)
	runtime.KeepAlive(cbfp)
	return Sword(r)
}

func OCILobWrite2(svchp *OCISvcCtx, errhp *OCIError, locp *OCILobLocator, byteAmtp, charAmtp *Oraub8, offset Oraub8, bufp unsafe.Pointer, buflen Oraub8, piece Ub1, ctxp unsafe.Pointer, cbfp unsafe.Pointer, csid Ub2, csfrm Ub1) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(locp))
	escape(unsafe.Pointer(byteAmtp))
	escape(unsafe.Pointer(charAmtp))
	escape(bufp)
	escape(ctxp)
	escape(cbfp)
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(unsafe.Pointer(locp))
	a[3] = uintptr(unsafe.Pointer(byteAmtp))
	a[4] = uintptr(unsafe.Pointer(charAmtp))
	a[5] = uintptr(offset)
	a[6] = uintptr(bufp)
	a[7] = uintptr(buflen)
	a[8] = uintptr(piece)
	a[9] = uintptr(ctxp)
	a[10] = uintptr(cbfp)
	a[11] = uintptr(csid)
	a[12] = uintptr(csfrm)
	r, _, _ := purego.SyscallN(fnOCILobWrite2, a[:13]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(locp)
	runtime.KeepAlive(byteAmtp)
	runtime.KeepAlive(charAmtp)
	runtime.KeepAlive(bufp)
	runtime.KeepAlive(ctxp)
	runtime.KeepAlive(cbfp)
	return Sword(r)
}

func OCILogoff(svchp *OCISvcCtx, errhp *OCIError) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(errhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	r, _, _ := purego.SyscallN(fnOCILogoff, a[:2]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(errhp)
	return Sword(r)
}

func OCILogon(envhp *OCIEnv, errhp *OCIError, svchp **OCISvcCtx, username *OraText, unameLen Ub4, password *OraText, passwdLen Ub4, dbname *OraText, dbnameLen Ub4) Sword {
	escape(unsafe.Pointer(envhp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(username))
	escape(unsafe.Pointer(password))
	escape(unsafe.Pointer(dbname))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(envhp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(unsafe.Pointer(svchp))
	a[3] = uintptr(unsafe.Pointer(username))
	a[4] = uintptr(unameLen)
	a[5] = uintptr(unsafe.Pointer(password))
	a[6] = uintptr(passwdLen)
	a[7] = uintptr(unsafe.Pointer(dbname))
	a[8] = uintptr(dbnameLen)
	r, _, _ := purego.SyscallN(fnOCILogon, a[:9]...)
	argsPool.Put(a)
	runtime.KeepAlive(envhp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(username)
	runtime.KeepAlive(password)
	runtime.KeepAlive(dbname)
	return Sword(r)
}

func OCINlsCharSetNameToId(envhp unsafe.Pointer, name *OraText) Ub2 {
	escape(envhp)
	escape(unsafe.Pointer(name))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(envhp)
	a[1] = uintptr(unsafe.Pointer(name))
	r, _, _ := purego.SyscallN(fnOCINlsCharSetNameToId, a[:2]...)
	argsPool.Put(a)
	runtime.KeepAlive(envhp)
	runtime.KeepAlive(name)
	return Ub2(r)
}

func OCIParamGet(hndlp unsafe.Pointer, htype Ub4, errhp *OCIError, parmdpp *unsafe.Pointer, pos Ub4) Sword {
	escape(hndlp)
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(parmdpp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(hndlp)
	a[1] = uintptr(htype)
	a[2] = uintptr(unsafe.Pointer(errhp))
	a[3] = uintptr(unsafe.Pointer(parmdpp))
	a[4] = uintptr(pos)
	r, _, _ := purego.SyscallN(fnOCIParamGet, a[:5]...)
	argsPool.Put(a)
	runtime.KeepAlive(hndlp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(parmdpp)
	return Sword(r)
}

func OCIPing(svchp *OCISvcCtx, errhp *OCIError, mode Ub4) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(errhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCIPing, a[:3]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(errhp)
	return Sword(r)
}

func OCIRowidToChar(rowidDesc *OCIRowid, outbfp *OraText, outbflp *Ub2, errhp *OCIError) Sword {
	escape(unsafe.Pointer(rowidDesc))
	escape(unsafe.Pointer(outbfp))
	escape(unsafe.Pointer(outbflp))
	escape(unsafe.Pointer(errhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(rowidDesc))
	a[1] = uintptr(unsafe.Pointer(outbfp))
	a[2] = uintptr(unsafe.Pointer(outbflp))
	a[3] = uintptr(unsafe.Pointer(errhp))
	r, _, _ := purego.SyscallN(fnOCIRowidToChar, a[:4]...)
	argsPool.Put(a)
	runtime.KeepAlive(rowidDesc)
	runtime.KeepAlive(outbfp)
	runtime.KeepAlive(outbflp)
	runtime.KeepAlive(errhp)
	return Sword(r)
}

func OCIServerAttach(srvhp *OCIServer, errhp *OCIError, dblink *OraText, dblinkLen Sb4, mode Ub4) Sword {
	escape(unsafe.Pointer(srvhp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(dblink))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(srvhp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(unsafe.Pointer(dblink))
	a[3] = uintptr(dblinkLen)
	a[4] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCIServerAttach, a[:5]...)
	argsPool.Put(a)
	runtime.KeepAlive(srvhp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(dblink)
	return Sword(r)
}

func OCIServerDetach(srvhp *OCIServer, errhp *OCIError, mode Ub4) Sword {
	escape(unsafe.Pointer(srvhp))
	escape(unsafe.Pointer(errhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(srvhp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCIServerDetach, a[:3]...)
	argsPool.Put(a)
	runtime.KeepAlive(srvhp)
	runtime.KeepAlive(errhp)
	return Sword(r)
}

func OCISessionBegin(svchp *OCISvcCtx, errhp *OCIError, usrhp *OCISession, credt Ub4, mode Ub4) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(usrhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(unsafe.Pointer(usrhp))
	a[3] = uintptr(credt)
	a[4] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCISessionBegin, a[:5]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(usrhp)
	return Sword(r)
}

func OCISessionEnd(svchp *OCISvcCtx, errhp *OCIError, usrhp *OCISession, mode Ub4) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(usrhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(unsafe.Pointer(usrhp))
	a[3] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCISessionEnd, a[:4]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(usrhp)
	return Sword(r)
}

func OCIStmtExecute(svchp *OCISvcCtx, stmtp *OCIStmt, errhp *OCIError, iters Ub4, rowoff Ub4, snapIn *OCISnapshot, snapOut *OCISnapshot, mode Ub4) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(stmtp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(snapIn))
	escape(unsafe.Pointer(snapOut))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(stmtp))
	a[2] = uintptr(unsafe.Pointer(errhp))
	a[3] = uintptr(iters)
	a[4] = uintptr(rowoff)
	a[5] = uintptr(unsafe.Pointer(snapIn))
	a[6] = uintptr(unsafe.Pointer(snapOut))
	a[7] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCIStmtExecute, a[:8]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(stmtp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(snapIn)
	runtime.KeepAlive(snapOut)
	return Sword(r)
}

func OCIStmtFetch2(stmtp *OCIStmt, errhp *OCIError, nrows Ub4, orientation Ub2, scrollOffset Sb4, mode Ub4) Sword {
	escape(unsafe.Pointer(stmtp))
	escape(unsafe.Pointer(errhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(stmtp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(nrows)
	a[3] = uintptr(orientation)
	a[4] = uintptr(scrollOffset)
	a[5] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCIStmtFetch2, a[:6]...)
	argsPool.Put(a)
	runtime.KeepAlive(stmtp)
	runtime.KeepAlive(errhp)
	return Sword(r)
}

func OCIStmtPrepare2(svchp *OCISvcCtx, stmtp **OCIStmt, errhp *OCIError, stmt *OraText, stmtLen Ub4, key *OraText, keyLen Ub4, language Ub4, mode Ub4) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(stmtp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(stmt))
	escape(unsafe.Pointer(key))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(stmtp))
	a[2] = uintptr(unsafe.Pointer(errhp))
	a[3] = uintptr(unsafe.Pointer(stmt))
	a[4] = uintptr(stmtLen)
	a[5] = uintptr(unsafe.Pointer(key))
	a[6] = uintptr(keyLen)
	a[7] = uintptr(language)
	a[8] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCIStmtPrepare2, a[:9]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(stmtp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(stmt)
	runtime.KeepAlive(key)
	return Sword(r)
}

func OCIStmtRelease(stmtp *OCIStmt, errhp *OCIError, key *OraText, keyLen Ub4, mode Ub4) Sword {
	escape(unsafe.Pointer(stmtp))
	escape(unsafe.Pointer(errhp))
	escape(unsafe.Pointer(key))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(stmtp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(unsafe.Pointer(key))
	a[3] = uintptr(keyLen)
	a[4] = uintptr(mode)
	r, _, _ := purego.SyscallN(fnOCIStmtRelease, a[:5]...)
	argsPool.Put(a)
	runtime.KeepAlive(stmtp)
	runtime.KeepAlive(errhp)
	runtime.KeepAlive(key)
	return Sword(r)
}

func OCITransCommit(svchp *OCISvcCtx, errhp *OCIError, flags Ub4) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(errhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(flags)
	r, _, _ := purego.SyscallN(fnOCITransCommit, a[:3]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(errhp)
	return Sword(r)
}

func OCITransRollback(svchp *OCISvcCtx, errhp *OCIError, flags Ub4) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(errhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(flags)
	r, _, _ := purego.SyscallN(fnOCITransRollback, a[:3]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(errhp)
	return Sword(r)
}

func OCITransStart(svchp *OCISvcCtx, errhp *OCIError, timeout Uword, flags Ub4) Sword {
	escape(unsafe.Pointer(svchp))
	escape(unsafe.Pointer(errhp))
	a := argsPool.Get().(*[maxArgs]uintptr)
	a[0] = uintptr(unsafe.Pointer(svchp))
	a[1] = uintptr(unsafe.Pointer(errhp))
	a[2] = uintptr(timeout)
	a[3] = uintptr(flags)
	r, _, _ := purego.SyscallN(fnOCITransStart, a[:4]...)
	argsPool.Put(a)
	runtime.KeepAlive(svchp)
	runtime.KeepAlive(errhp)
	return Sword(r)
}
