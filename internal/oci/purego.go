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
	r, _, _ := purego.SyscallN(fnMalloc, size)
	return *(*unsafe.Pointer)(unsafe.Pointer(&r))
}

// Free frees C memory.
func Free(p unsafe.Pointer) {
	purego.SyscallN(fnFree, uintptr(p))
}

// The wrappers below call into the OCI library through purego.SyscallN,
// which avoids the reflection (and per-call allocations) of RegisterFunc.
// Pointers are converted to uintptr inside the call expression so that they
// stay alive for the duration of the call.

func OCIAttrGet(trgthndlp unsafe.Pointer, trghndltyp Ub4, attributep unsafe.Pointer, sizep *Ub4, attrtype Ub4, errhp *OCIError) Sword {
	r, _, _ := purego.SyscallN(fnOCIAttrGet, uintptr(trgthndlp), uintptr(trghndltyp), uintptr(attributep), uintptr(unsafe.Pointer(sizep)), uintptr(attrtype), uintptr(unsafe.Pointer(errhp)))
	return Sword(r)
}

func OCIAttrSet(trgthndlp unsafe.Pointer, trghndltyp Ub4, attributep unsafe.Pointer, size Ub4, attrtype Ub4, errhp *OCIError) Sword {
	r, _, _ := purego.SyscallN(fnOCIAttrSet, uintptr(trgthndlp), uintptr(trghndltyp), uintptr(attributep), uintptr(size), uintptr(attrtype), uintptr(unsafe.Pointer(errhp)))
	return Sword(r)
}

func OCIBindByName(stmtp *OCIStmt, bindp **OCIBind, errhp *OCIError, placeholder *OraText, placehLen Sb4, valuep unsafe.Pointer, valueSz Sb4, dty Ub2, indp unsafe.Pointer, alenp *Ub2, rcodep *Ub2, maxarrLen Ub4, curelep *Ub4, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIBindByName, uintptr(unsafe.Pointer(stmtp)), uintptr(unsafe.Pointer(bindp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(placeholder)), uintptr(placehLen), uintptr(valuep), uintptr(valueSz), uintptr(dty), uintptr(indp), uintptr(unsafe.Pointer(alenp)), uintptr(unsafe.Pointer(rcodep)), uintptr(maxarrLen), uintptr(unsafe.Pointer(curelep)), uintptr(mode))
	return Sword(r)
}

func OCIBindByPos(stmtp *OCIStmt, bindp **OCIBind, errhp *OCIError, position Ub4, valuep unsafe.Pointer, valueSz Sb4, dty Ub2, indp unsafe.Pointer, alenp *Ub2, rcodep *Ub2, maxarrLen Ub4, curelep *Ub4, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIBindByPos, uintptr(unsafe.Pointer(stmtp)), uintptr(unsafe.Pointer(bindp)), uintptr(unsafe.Pointer(errhp)), uintptr(position), uintptr(valuep), uintptr(valueSz), uintptr(dty), uintptr(indp), uintptr(unsafe.Pointer(alenp)), uintptr(unsafe.Pointer(rcodep)), uintptr(maxarrLen), uintptr(unsafe.Pointer(curelep)), uintptr(mode))
	return Sword(r)
}

func OCIBreak(hndlp unsafe.Pointer, errhp *OCIError) Sword {
	r, _, _ := purego.SyscallN(fnOCIBreak, uintptr(hndlp), uintptr(unsafe.Pointer(errhp)))
	return Sword(r)
}

func OCIDateTimeConstruct(hndl unsafe.Pointer, err *OCIError, datetime *OCIDateTime, yr Sb2, mnth, dy, hr, mm, ss Ub1, fsec Ub4, timezone *OraText, timezoneLength uintptr) Sword {
	r, _, _ := purego.SyscallN(fnOCIDateTimeConstruct, uintptr(hndl), uintptr(unsafe.Pointer(err)), uintptr(unsafe.Pointer(datetime)), uintptr(yr), uintptr(mnth), uintptr(dy), uintptr(hr), uintptr(mm), uintptr(ss), uintptr(fsec), uintptr(unsafe.Pointer(timezone)), uintptr(timezoneLength))
	return Sword(r)
}

func OCIDateTimeGetDate(hndl unsafe.Pointer, err *OCIError, date *OCIDateTime, yr *Sb2, mnth, dy *Ub1) Sword {
	r, _, _ := purego.SyscallN(fnOCIDateTimeGetDate, uintptr(hndl), uintptr(unsafe.Pointer(err)), uintptr(unsafe.Pointer(date)), uintptr(unsafe.Pointer(yr)), uintptr(unsafe.Pointer(mnth)), uintptr(unsafe.Pointer(dy)))
	return Sword(r)
}

func OCIDateTimeGetTime(hndl unsafe.Pointer, err *OCIError, datetime *OCIDateTime, hr, mm, ss *Ub1, fsec *Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIDateTimeGetTime, uintptr(hndl), uintptr(unsafe.Pointer(err)), uintptr(unsafe.Pointer(datetime)), uintptr(unsafe.Pointer(hr)), uintptr(unsafe.Pointer(mm)), uintptr(unsafe.Pointer(ss)), uintptr(unsafe.Pointer(fsec)))
	return Sword(r)
}

func OCIDateTimeGetTimeZoneOffset(hndl unsafe.Pointer, err *OCIError, datetime *OCIDateTime, hr, mm *Sb1) Sword {
	r, _, _ := purego.SyscallN(fnOCIDateTimeGetTimeZoneOffset, uintptr(hndl), uintptr(unsafe.Pointer(err)), uintptr(unsafe.Pointer(datetime)), uintptr(unsafe.Pointer(hr)), uintptr(unsafe.Pointer(mm)))
	return Sword(r)
}

func OCIDefineByPos(stmtp *OCIStmt, defnp **OCIDefine, errhp *OCIError, position Ub4, valuep unsafe.Pointer, valueSz Sb4, dty Ub2, indp unsafe.Pointer, rlenp *Ub2, rcodep *Ub2, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIDefineByPos, uintptr(unsafe.Pointer(stmtp)), uintptr(unsafe.Pointer(defnp)), uintptr(unsafe.Pointer(errhp)), uintptr(position), uintptr(valuep), uintptr(valueSz), uintptr(dty), uintptr(indp), uintptr(unsafe.Pointer(rlenp)), uintptr(unsafe.Pointer(rcodep)), uintptr(mode))
	return Sword(r)
}

func OCIDescriptorAlloc(parenth unsafe.Pointer, descpp *unsafe.Pointer, typ Ub4, xtramemSz uintptr, usrmempp *unsafe.Pointer) Sword {
	r, _, _ := purego.SyscallN(fnOCIDescriptorAlloc, uintptr(parenth), uintptr(unsafe.Pointer(descpp)), uintptr(typ), uintptr(xtramemSz), uintptr(unsafe.Pointer(usrmempp)))
	return Sword(r)
}

func OCIDescriptorFree(descp unsafe.Pointer, typ Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIDescriptorFree, uintptr(descp), uintptr(typ))
	return Sword(r)
}

func OCIEnvCreate(envp **OCIEnv, mode Ub4, ctxp, malocfp, ralocfp, mfreefp unsafe.Pointer, xtramemSz uintptr, usrmempp *unsafe.Pointer) Sword {
	r, _, _ := purego.SyscallN(fnOCIEnvCreate, uintptr(unsafe.Pointer(envp)), uintptr(mode), uintptr(ctxp), uintptr(malocfp), uintptr(ralocfp), uintptr(mfreefp), uintptr(xtramemSz), uintptr(unsafe.Pointer(usrmempp)))
	return Sword(r)
}

func OCIEnvNlsCreate(envp **OCIEnv, mode Ub4, ctxp, malocfp, ralocfp, mfreefp unsafe.Pointer, xtramemSz uintptr, usrmempp *unsafe.Pointer, charset, ncharset Ub2) Sword {
	r, _, _ := purego.SyscallN(fnOCIEnvNlsCreate, uintptr(unsafe.Pointer(envp)), uintptr(mode), uintptr(ctxp), uintptr(malocfp), uintptr(ralocfp), uintptr(mfreefp), uintptr(xtramemSz), uintptr(unsafe.Pointer(usrmempp)), uintptr(charset), uintptr(ncharset))
	return Sword(r)
}

func OCIErrorGet(hndlp unsafe.Pointer, recordno Ub4, sqlstate *OraText, errcodep *Sb4, bufp *OraText, bufsiz Ub4, typ Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIErrorGet, uintptr(hndlp), uintptr(recordno), uintptr(unsafe.Pointer(sqlstate)), uintptr(unsafe.Pointer(errcodep)), uintptr(unsafe.Pointer(bufp)), uintptr(bufsiz), uintptr(typ))
	return Sword(r)
}

func OCIHandleAlloc(parenth unsafe.Pointer, hndlpp *unsafe.Pointer, typ Ub4, xtramemSz uintptr, usrmempp *unsafe.Pointer) Sword {
	r, _, _ := purego.SyscallN(fnOCIHandleAlloc, uintptr(parenth), uintptr(unsafe.Pointer(hndlpp)), uintptr(typ), uintptr(xtramemSz), uintptr(unsafe.Pointer(usrmempp)))
	return Sword(r)
}

func OCIHandleFree(hndlp unsafe.Pointer, typ Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIHandleFree, uintptr(hndlp), uintptr(typ))
	return Sword(r)
}

func OCIIntervalGetDaySecond(hndl unsafe.Pointer, err *OCIError, dy, hr, mm, ss, fsec *Sb4, result *OCIInterval) Sword {
	r, _, _ := purego.SyscallN(fnOCIIntervalGetDaySecond, uintptr(hndl), uintptr(unsafe.Pointer(err)), uintptr(unsafe.Pointer(dy)), uintptr(unsafe.Pointer(hr)), uintptr(unsafe.Pointer(mm)), uintptr(unsafe.Pointer(ss)), uintptr(unsafe.Pointer(fsec)), uintptr(unsafe.Pointer(result)))
	return Sword(r)
}

func OCIIntervalGetYearMonth(hndl unsafe.Pointer, err *OCIError, yr, mnth *Sb4, result *OCIInterval) Sword {
	r, _, _ := purego.SyscallN(fnOCIIntervalGetYearMonth, uintptr(hndl), uintptr(unsafe.Pointer(err)), uintptr(unsafe.Pointer(yr)), uintptr(unsafe.Pointer(mnth)), uintptr(unsafe.Pointer(result)))
	return Sword(r)
}

func OCILobCharSetForm(envhp *OCIEnv, errhp *OCIError, locp *OCILobLocator, csfrm *Ub1) Sword {
	r, _, _ := purego.SyscallN(fnOCILobCharSetForm, uintptr(unsafe.Pointer(envhp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(locp)), uintptr(unsafe.Pointer(csfrm)))
	return Sword(r)
}

func OCILobCreateTemporary(svchp *OCISvcCtx, errhp *OCIError, locp *OCILobLocator, csid Ub2, csfrm Ub1, lobtype Ub1, cache Boolean, duration Ub2) Sword {
	r, _, _ := purego.SyscallN(fnOCILobCreateTemporary, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(locp)), uintptr(csid), uintptr(csfrm), uintptr(lobtype), uintptr(cache), uintptr(duration))
	return Sword(r)
}

func OCILobGetLength2(svchp *OCISvcCtx, errhp *OCIError, locp *OCILobLocator, lenp *Oraub8) Sword {
	r, _, _ := purego.SyscallN(fnOCILobGetLength2, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(locp)), uintptr(unsafe.Pointer(lenp)))
	return Sword(r)
}

func OCILobRead2(svchp *OCISvcCtx, errhp *OCIError, locp *OCILobLocator, byteAmtp, charAmtp *Oraub8, offset Oraub8, bufp unsafe.Pointer, bufl Oraub8, piece Ub1, ctxp unsafe.Pointer, cbfp unsafe.Pointer, csid Ub2, csfrm Ub1) Sword {
	r, _, _ := purego.SyscallN(fnOCILobRead2, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(locp)), uintptr(unsafe.Pointer(byteAmtp)), uintptr(unsafe.Pointer(charAmtp)), uintptr(offset), uintptr(bufp), uintptr(bufl), uintptr(piece), uintptr(ctxp), uintptr(cbfp), uintptr(csid), uintptr(csfrm))
	return Sword(r)
}

func OCILobWrite2(svchp *OCISvcCtx, errhp *OCIError, locp *OCILobLocator, byteAmtp, charAmtp *Oraub8, offset Oraub8, bufp unsafe.Pointer, buflen Oraub8, piece Ub1, ctxp unsafe.Pointer, cbfp unsafe.Pointer, csid Ub2, csfrm Ub1) Sword {
	r, _, _ := purego.SyscallN(fnOCILobWrite2, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(locp)), uintptr(unsafe.Pointer(byteAmtp)), uintptr(unsafe.Pointer(charAmtp)), uintptr(offset), uintptr(bufp), uintptr(buflen), uintptr(piece), uintptr(ctxp), uintptr(cbfp), uintptr(csid), uintptr(csfrm))
	return Sword(r)
}

func OCILogoff(svchp *OCISvcCtx, errhp *OCIError) Sword {
	r, _, _ := purego.SyscallN(fnOCILogoff, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(errhp)))
	return Sword(r)
}

func OCILogon(envhp *OCIEnv, errhp *OCIError, svchp **OCISvcCtx, username *OraText, unameLen Ub4, password *OraText, passwdLen Ub4, dbname *OraText, dbnameLen Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCILogon, uintptr(unsafe.Pointer(envhp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(username)), uintptr(unameLen), uintptr(unsafe.Pointer(password)), uintptr(passwdLen), uintptr(unsafe.Pointer(dbname)), uintptr(dbnameLen))
	return Sword(r)
}

func OCINlsCharSetNameToId(envhp unsafe.Pointer, name *OraText) Ub2 {
	r, _, _ := purego.SyscallN(fnOCINlsCharSetNameToId, uintptr(envhp), uintptr(unsafe.Pointer(name)))
	return Ub2(r)
}

func OCIParamGet(hndlp unsafe.Pointer, htype Ub4, errhp *OCIError, parmdpp *unsafe.Pointer, pos Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIParamGet, uintptr(hndlp), uintptr(htype), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(parmdpp)), uintptr(pos))
	return Sword(r)
}

func OCIPing(svchp *OCISvcCtx, errhp *OCIError, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIPing, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(errhp)), uintptr(mode))
	return Sword(r)
}

func OCIRowidToChar(rowidDesc *OCIRowid, outbfp *OraText, outbflp *Ub2, errhp *OCIError) Sword {
	r, _, _ := purego.SyscallN(fnOCIRowidToChar, uintptr(unsafe.Pointer(rowidDesc)), uintptr(unsafe.Pointer(outbfp)), uintptr(unsafe.Pointer(outbflp)), uintptr(unsafe.Pointer(errhp)))
	return Sword(r)
}

func OCIServerAttach(srvhp *OCIServer, errhp *OCIError, dblink *OraText, dblinkLen Sb4, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIServerAttach, uintptr(unsafe.Pointer(srvhp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(dblink)), uintptr(dblinkLen), uintptr(mode))
	return Sword(r)
}

func OCIServerDetach(srvhp *OCIServer, errhp *OCIError, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIServerDetach, uintptr(unsafe.Pointer(srvhp)), uintptr(unsafe.Pointer(errhp)), uintptr(mode))
	return Sword(r)
}

func OCISessionBegin(svchp *OCISvcCtx, errhp *OCIError, usrhp *OCISession, credt Ub4, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCISessionBegin, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(usrhp)), uintptr(credt), uintptr(mode))
	return Sword(r)
}

func OCISessionEnd(svchp *OCISvcCtx, errhp *OCIError, usrhp *OCISession, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCISessionEnd, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(usrhp)), uintptr(mode))
	return Sword(r)
}

func OCIStmtExecute(svchp *OCISvcCtx, stmtp *OCIStmt, errhp *OCIError, iters Ub4, rowoff Ub4, snapIn *OCISnapshot, snapOut *OCISnapshot, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIStmtExecute, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(stmtp)), uintptr(unsafe.Pointer(errhp)), uintptr(iters), uintptr(rowoff), uintptr(unsafe.Pointer(snapIn)), uintptr(unsafe.Pointer(snapOut)), uintptr(mode))
	return Sword(r)
}

func OCIStmtFetch2(stmtp *OCIStmt, errhp *OCIError, nrows Ub4, orientation Ub2, scrollOffset Sb4, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIStmtFetch2, uintptr(unsafe.Pointer(stmtp)), uintptr(unsafe.Pointer(errhp)), uintptr(nrows), uintptr(orientation), uintptr(scrollOffset), uintptr(mode))
	return Sword(r)
}

func OCIStmtPrepare2(svchp *OCISvcCtx, stmtp **OCIStmt, errhp *OCIError, stmt *OraText, stmtLen Ub4, key *OraText, keyLen Ub4, language Ub4, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIStmtPrepare2, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(stmtp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(stmt)), uintptr(stmtLen), uintptr(unsafe.Pointer(key)), uintptr(keyLen), uintptr(language), uintptr(mode))
	return Sword(r)
}

func OCIStmtRelease(stmtp *OCIStmt, errhp *OCIError, key *OraText, keyLen Ub4, mode Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCIStmtRelease, uintptr(unsafe.Pointer(stmtp)), uintptr(unsafe.Pointer(errhp)), uintptr(unsafe.Pointer(key)), uintptr(keyLen), uintptr(mode))
	return Sword(r)
}

func OCITransCommit(svchp *OCISvcCtx, errhp *OCIError, flags Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCITransCommit, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(errhp)), uintptr(flags))
	return Sword(r)
}

func OCITransRollback(svchp *OCISvcCtx, errhp *OCIError, flags Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCITransRollback, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(errhp)), uintptr(flags))
	return Sword(r)
}

func OCITransStart(svchp *OCISvcCtx, errhp *OCIError, timeout Uword, flags Ub4) Sword {
	r, _, _ := purego.SyscallN(fnOCITransStart, uintptr(unsafe.Pointer(svchp)), uintptr(unsafe.Pointer(errhp)), uintptr(timeout), uintptr(flags))
	return Sword(r)
}
