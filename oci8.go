package oci8

import (
	"database/sql/driver"
	"errors"
	"fmt"
	"io/ioutil"
	"log"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"
	"unsafe"

	"github.com/mattn/go-oci8/internal/oci"
)

// ParseDSN parses a DSN used to connect to Oracle
//
// It expects to receive a string in the form:
//
// [username/[password]@]host[:port][/service_name][?param1=value1&...&paramN=valueN]
//
// Connection timeout can be set in the Oracle files: sqlnet.ora as SQLNET.OUTBOUND_CONNECT_TIMEOUT or tnsnames.ora as CONNECT_TIMEOUT
//
// Supported parameters are:
//
// loc - the time location for reading timestamp (without time zone). Defaults to UTC
// Note that writing a timestamp (without time zone) just truncates the time zone.
//
// isolation - the isolation level that can be set to: READONLY, SERIALIZABLE, or DEFAULT
//
// prefetch_rows - the number of top level rows to be prefetched. Defaults to 0. A 0 means unlimited rows.
//
// prefetch_memory - the max memory for top level rows to be prefetched. Defaults to 65536. A 0 means unlimited memory.
//
// questionph - when true, enables question mark placeholders. Defaults to false. (uses strconv.ParseBool to check for true)
func ParseDSN(dsnString string) (dsn *DSN, err error) {

	if dsnString == "" {
		return nil, errors.New("empty dsn")
	}

	const prefix = "oracle://"

	if strings.HasPrefix(dsnString, prefix) {
		dsnString = dsnString[len(prefix):]
	}

	dsn = &DSN{
		prefetchRows:    0,
		prefetchMemory:  65536,
		stmtCacheSize:   0,
		operationMode:   oci.OCI_DEFAULT,
		transactionMode: oci.OCI_TRANS_READWRITE,
		timeLocation:    time.UTC,
	}

	authority, dsnString := splitRight(dsnString, "@")
	if authority != "" {
		dsn.Username, dsn.Password, err = parseAuthority(authority)
		if err != nil {
			return nil, err
		}
	}

	host, params := splitRight(dsnString, "?")

	if host, err = unescape(host, encodeHost); err != nil {
		return nil, err
	}

	dsn.Connect = host

	qp, err := ParseQuery(params)
	if err != nil {
		return nil, fmt.Errorf("invalid dsn parameters: %v", err)
	}
	for k, v := range qp {
		switch k {
		case "loc":
			if len(v) > 0 {
				if dsn.timeLocation, err = time.LoadLocation(v[0]); err != nil {
					return nil, fmt.Errorf("Invalid loc: %v: %v", v[0], err)
				}
			}
		case "isolation":
			switch v[0] {
			case "READONLY":
				dsn.transactionMode = oci.OCI_TRANS_READONLY
			case "SERIALIZABLE":
				dsn.transactionMode = oci.OCI_TRANS_SERIALIZABLE
			case "DEFAULT":
				dsn.transactionMode = oci.OCI_TRANS_READWRITE
			default:
				return nil, fmt.Errorf("Invalid isolation: %v", v[0])
			}
		case "questionph":
			dsn.enableQMPlaceholders, err = strconv.ParseBool(v[0])
			if err != nil {
				return nil, fmt.Errorf("Invalid questionph: %v", v[0])
			}
		case "prefetch_rows":
			z, err := strconv.ParseUint(v[0], 10, 32)
			if err != nil {
				return nil, fmt.Errorf("invalid prefetch_rows: %v", v[0])
			}
			dsn.prefetchRows = ub4(z)
		case "prefetch_memory":
			z, err := strconv.ParseUint(v[0], 10, 32)
			if err != nil {
				return nil, fmt.Errorf("invalid prefetch_memory: %v", v[0])
			}
			dsn.prefetchMemory = ub4(z)
		case "as":
			switch v[0] {
			case "SYSDBA", "sysdba":
				dsn.operationMode = oci.OCI_SYSDBA
			case "SYSASM", "sysasm":
				dsn.operationMode = oci.OCI_SYSASM
			case "SYSOPER", "sysoper":
				dsn.operationMode = oci.OCI_SYSOPER
			default:
				return nil, fmt.Errorf("Invalid as: %v", v[0])
			}
		case "stmt_cache_size":
			z, err := strconv.ParseUint(v[0], 10, 32)
			if err != nil {
				return nil, fmt.Errorf("invalid stmt_cache_size: %v", v[0])
			}
			dsn.stmtCacheSize = ub4(z)
		}
	}

	return dsn, nil
}

// Commit transaction commit
func (tx *Tx) Commit() error {
	tx.conn.inTransaction = false
	if rv := oci.OCITransCommit(
		tx.conn.svc,
		tx.conn.errHandle,
		0,
	); rv != oci.OCI_SUCCESS {
		return tx.conn.getError(rv)
	}
	return nil
}

// Rollback transaction rollback
func (tx *Tx) Rollback() error {
	tx.conn.inTransaction = false
	if rv := oci.OCITransRollback(
		tx.conn.svc,
		tx.conn.errHandle,
		0,
	); rv != oci.OCI_SUCCESS {
		return tx.conn.getError(rv)
	}
	return nil
}

// Open opens a new database connection
func (drv *DriverStruct) Open(dsnString string) (driver.Conn, error) {
	var err error
	var dsn *DSN
	if dsn, err = ParseDSN(dsnString); err != nil {
		return nil, err
	}

	if err = initOCI(); err != nil {
		return nil, err
	}

	conn := Conn{
		operationMode: dsn.operationMode,
		stmtCacheSize: dsn.stmtCacheSize,
		logger:        drv.Logger,
	}
	if conn.logger == nil {
		conn.logger = log.New(ioutil.Discard, "", 0)
	}

	// environment handle
	var envP *oci.OCIEnv
	envPP := &envP
	var result sword
	charset := ub2(0)

	if os.Getenv("NLS_LANG") == "" && os.Getenv("NLS_NCHAR") == "" {
		charset = defaultCharset
	}

	result = oci.OCIEnvNlsCreate(
		envPP,            // pointer to a handle to the environment
		oci.OCI_THREADED, // environment mode: https://docs.oracle.com/cd/B28359_01/appdev.111/b28395/oci16rel001.htm#LNOCI87683
		nil,              // Specifies the user-defined context for the memory callback routines.
		nil,              // Specifies the user-defined memory allocation function. If mode is OCI_THREADED, this memory allocation routine must be thread-safe.
		nil,              // Specifies the user-defined memory re-allocation function. If the mode is OCI_THREADED, this memory allocation routine must be thread safe.
		nil,              // Specifies the user-defined memory free function. If mode is OCI_THREADED, this memory free routine must be thread-safe.
		0,                // Specifies the amount of user memory to be allocated for the duration of the environment.
		nil,              // Returns a pointer to the user memory of size xtramemsz allocated by the call for the user.
		charset,          // The client-side character set for the current environment handle. If it is 0, the NLS_LANG setting is used.
		charset,          // The client-side national character set for the current environment handle. If it is 0, NLS_NCHAR setting is used.
	)
	if result != oci.OCI_SUCCESS {
		return nil, errors.New("OCIEnvNlsCreate error")
	}
	conn.env = *envPP

	// defer on error handle free
	var doneSessionBegin bool
	var doneServerAttach bool
	var doneLogon bool
	defer func(errP *error) {
		if *errP != nil {
			if doneSessionBegin {
				oci.OCISessionEnd(
					conn.svc,
					conn.errHandle,
					conn.usrSession,
					oci.OCI_DEFAULT,
				)
			}
			if doneLogon {
				oci.OCILogoff(
					conn.svc,
					conn.errHandle,
				)
			}
			if doneServerAttach {
				oci.OCIServerDetach(
					conn.srv,
					conn.errHandle,
					oci.OCI_DEFAULT,
				)
			}
			if conn.txHandle != nil {
				oci.OCIHandleFree(unsafe.Pointer(conn.txHandle), oci.OCI_HTYPE_TRANS)
				conn.txHandle = nil
			}
			if conn.usrSession != nil {
				oci.OCIHandleFree(unsafe.Pointer(conn.usrSession), oci.OCI_HTYPE_SESSION)
				conn.usrSession = nil
			}
			if conn.svc != nil {
				oci.OCIHandleFree(unsafe.Pointer(conn.svc), oci.OCI_HTYPE_SVCCTX)
				conn.svc = nil
			}
			if conn.srv != nil {
				oci.OCIHandleFree(unsafe.Pointer(conn.srv), oci.OCI_HTYPE_SERVER)
				conn.srv = nil
			}
			if conn.errHandle != nil {
				oci.OCIHandleFree(unsafe.Pointer(conn.errHandle), oci.OCI_HTYPE_ERROR)
				conn.errHandle = nil
			}
			oci.OCIHandleFree(unsafe.Pointer(conn.env), oci.OCI_HTYPE_ENV)
		}
	}(&err)

	// error handle
	var handleTemp unsafe.Pointer
	handle := &handleTemp
	result = oci.OCIHandleAlloc(
		unsafe.Pointer(conn.env), // An environment handle
		handle,                   // Returns a handle
		oci.OCI_HTYPE_ERROR,      // type of handle: https://docs.oracle.com/cd/B28359_01/appdev.111/b28395/oci02bas.htm#LNOCI87581
		0,                        // amount of user memory to be allocated
		nil,                      // Returns a pointer to the user memory
	)
	if result != oci.OCI_SUCCESS {
		// TODO: error handle not yet allocated, how to get string error from oracle?
		err = errors.New("allocate error handle error")
		return nil, err
	}
	conn.errHandle = (*oci.OCIError)(*handle)

	connectString := cString(dsn.Connect)
	defer oci.Free(unsafe.Pointer(connectString))
	username := cString(dsn.Username)
	defer oci.Free(unsafe.Pointer(username))
	password := cString(dsn.Password)
	defer oci.Free(unsafe.Pointer(password))

	if useOCISessionBegin {
		// server handle
		handle, _, err = conn.ociHandleAlloc(oci.OCI_HTYPE_SERVER, 0)
		if err != nil {
			return nil, fmt.Errorf("allocate server handle error: %v", err)
		}
		conn.srv = (*oci.OCIServer)(*handle)

		if len(dsn.Connect) < 1 {
			result = oci.OCIServerAttach(
				conn.srv,        // uninitialized server handle, which gets initialized by this call. Passing in an initialized server handle causes an error.
				conn.errHandle,  // error handle
				nil,             // connect string or a service point
				0,               // length of the database server
				oci.OCI_DEFAULT, // mode of operation: OCI_DEFAULT or OCI_CPOOL
			)
		} else {
			result = oci.OCIServerAttach(
				conn.srv,              // uninitialized server handle, which gets initialized by this call. Passing in an initialized server handle causes an error.
				conn.errHandle,        // error handle
				connectString,         // connect string or a service point
				sb4(len(dsn.Connect)), // length of the database server
				oci.OCI_DEFAULT,       // mode of operation: OCI_DEFAULT or OCI_CPOOL
			)
		}
		if result != oci.OCI_SUCCESS {
			err = conn.getError(result)
			return nil, conn.getError(result)
		}
		doneServerAttach = true

		// service handle
		handle, _, err = conn.ociHandleAlloc(oci.OCI_HTYPE_SVCCTX, 0)
		if err != nil {
			return nil, fmt.Errorf("allocate service handle error: %v", err)
		}
		conn.svc = (*oci.OCISvcCtx)(*handle)

		// sets the server context attribute of the service context
		err = conn.ociAttrSet(unsafe.Pointer(conn.svc), oci.OCI_HTYPE_SVCCTX, unsafe.Pointer(conn.srv), 0, oci.OCI_ATTR_SERVER)
		if err != nil {
			return nil, fmt.Errorf("server context attribute set error: %v", err)
		}

		// user session handle
		handle, _, err = conn.ociHandleAlloc(oci.OCI_HTYPE_SESSION, 0)
		if err != nil {
			return nil, fmt.Errorf("allocate user session handle error: %v", err)
		}
		conn.usrSession = (*oci.OCISession)(*handle)

		credentialType := ub4(oci.OCI_CRED_EXT)
		if len(dsn.Username) > 0 {
			// specifies a username to use for authentication
			err = conn.ociAttrSet(unsafe.Pointer(conn.usrSession), oci.OCI_HTYPE_SESSION, unsafe.Pointer(username), ub4(len(dsn.Username)), oci.OCI_ATTR_USERNAME)
			if err != nil {
				return nil, fmt.Errorf("username attribute set error: %v", err)
			}

			// specifies a password to use for authentication
			err = conn.ociAttrSet(unsafe.Pointer(conn.usrSession), oci.OCI_HTYPE_SESSION, unsafe.Pointer(password), ub4(len(dsn.Password)), oci.OCI_ATTR_PASSWORD)
			if err != nil {
				return nil, fmt.Errorf("password attribute set error: %v", err)
			}

			credentialType = oci.OCI_CRED_RDBMS
		}

		result = oci.OCISessionBegin(
			conn.svc,           // service context
			conn.errHandle,     // error handle
			conn.usrSession,    // user session context
			credentialType,     // type of credentials to use for establishing the user session: OCI_CRED_RDBMS or OCI_CRED_EXT
			conn.operationMode, // mode of operation. https://docs.oracle.com/cd/B28359_01/appdev.111/b28395/oci16rel001.htm#LNOCI87690
		)
		if result != oci.OCI_SUCCESS && result != oci.OCI_SUCCESS_WITH_INFO {
			err = conn.getError(result)
			return nil, err
		}
		doneSessionBegin = true

		// sets the authentication context attribute of the service context
		err = conn.ociAttrSet(unsafe.Pointer(conn.svc), oci.OCI_HTYPE_SVCCTX, unsafe.Pointer(conn.usrSession), 0, oci.OCI_ATTR_SESSION)
		if err != nil {
			return nil, fmt.Errorf("authentication context attribute set error: %v", err)
		}

		if dsn.stmtCacheSize > 0 {
			stmtCacheSize := dsn.stmtCacheSize
			err = conn.ociAttrSet(unsafe.Pointer(conn.svc), oci.OCI_HTYPE_SVCCTX, unsafe.Pointer(&stmtCacheSize), 0, oci.OCI_ATTR_STMTCACHESIZE)
			if err != nil {
				return nil, fmt.Errorf("stmt cache size attribute set error: %v", err)
			}
		}

	} else {

		var svcCtxP *oci.OCISvcCtx
		svcCtxPP := &svcCtxP
		result = oci.OCILogon(
			conn.env,               // environment handle
			conn.errHandle,         // error handle
			svcCtxPP,               // service context pointer
			username,               // user name. Must be in the encoding specified by the charset parameter of a previous call to OCIEnvNlsCreate().
			ub4(len(dsn.Username)), // length of user name, in number of bytes, regardless of the encoding
			password,               // user's password. Must be in the encoding specified by the charset parameter of a previous call to OCIEnvNlsCreate().
			ub4(len(dsn.Password)), // length of password, in number of bytes, regardless of the encoding.
			connectString,          // name of the database to connect to. Must be in the encoding specified by the charset parameter of a previous call to OCIEnvNlsCreate().
			ub4(len(dsn.Connect)),  // length of dbname, in number of bytes, regardless of the encoding.
		)
		if result != oci.OCI_SUCCESS && result != oci.OCI_SUCCESS_WITH_INFO {
			err = conn.getError(result)
			return nil, err
		}
		conn.svc = *svcCtxPP
		doneLogon = true
	}

	// Create transaction context.
	handle, _, err = conn.ociHandleAlloc(oci.OCI_HTYPE_TRANS, 0)
	if err != nil {
		return nil, fmt.Errorf("allocate transaction handle error: %v", err)
	}
	conn.txHandle = (*oci.OCITrans)(*handle)

	// Set transaction context attribute of the service context.
	err = conn.ociAttrSet(unsafe.Pointer(conn.svc), oci.OCI_HTYPE_SVCCTX, *handle, 0, oci.OCI_ATTR_TRANS)
	if err != nil {
		return nil, fmt.Errorf("service context attribute set error: %v", err)
	}

	conn.transactionMode = dsn.transactionMode
	conn.prefetchRows = dsn.prefetchRows
	conn.prefetchMemory = dsn.prefetchMemory
	conn.timeLocation = dsn.timeLocation
	conn.enableQMPlaceholders = dsn.enableQMPlaceholders

	return &conn, nil
}

// lastInsertIDSize is how many rowids handed out by LastInsertId are kept
// for GetLastInsertId.
const lastInsertIDSize = 4096

// lastInsertIDs maps the ids returned by Result.LastInsertId to rowids. It is
// a ring of the most recent lastInsertIDSize entries; each slot records its id
// so that a lookup of an overwritten id fails instead of returning another
// row's rowid.
var lastInsertIDs struct {
	sync.Mutex
	last    int64
	entries [lastInsertIDSize]struct {
		id    int64
		rowid string
	}
}

// GetLastInsertId returns the rowid for an id returned by LastInsertId.
// The rowids of the most recent 4096 LastInsertId calls in the process are
// kept; for an older or unknown id it returns an empty string.
func GetLastInsertId(id int64) string {
	if id <= 0 {
		return ""
	}
	lastInsertIDs.Lock()
	defer lastInsertIDs.Unlock()
	entry := &lastInsertIDs.entries[id%lastInsertIDSize]
	if entry.id != id {
		return ""
	}
	return entry.rowid
}

// LastInsertId returns a unique id for the rowid of the inserted row. Pass it
// to GetLastInsertId to get the rowid.
func (result *Result) LastInsertId() (int64, error) {
	if result.rowidErr != nil {
		return 0, result.rowidErr
	}
	lastInsertIDs.Lock()
	defer lastInsertIDs.Unlock()
	if result.lastInsertID != 0 && lastInsertIDs.entries[result.lastInsertID%lastInsertIDSize].id == result.lastInsertID {
		return result.lastInsertID, nil
	}
	// first call, or the entry was overwritten since: register under a new id
	// (reusing the old one would overwrite a newer entry in its slot)
	lastInsertIDs.last++
	result.lastInsertID = lastInsertIDs.last
	entry := &lastInsertIDs.entries[result.lastInsertID%lastInsertIDSize]
	entry.id = result.lastInsertID
	entry.rowid = result.rowid
	return result.lastInsertID, nil
}

// RowsAffected returns rows affected
func (result *Result) RowsAffected() (int64, error) {
	return result.rowsAffected, result.rowsAffectedErr
}

// converts "?" characters to  :1, :2, ... :n
func placeholders(sql string) string {
	n := 0
	return phre.ReplaceAllStringFunc(sql, func(string) string {
		n++
		return ":" + strconv.Itoa(n)
	})
}

func timezoneToLocation(hour int64, minute int64) *time.Location {
	if minute != 0 || hour > 14 || hour < -12 {
		// create location with FixedZone
		// note that for negative offsets both hour and minute are negative
		offset := (3600 * int(hour)) + (60 * int(minute))
		name := "+"
		if hour < 0 || minute < 0 {
			name = "-"
			hour = -hour
			minute = -minute
		}
		name += strconv.FormatInt(hour, 10) + ":"
		if minute < 10 {
			name += "0"
		}
		name += strconv.FormatInt(minute, 10)
		return time.FixedZone(name, offset)
	}

	// use location from timeLocations cache
	return timeLocations[12+hour]
}
