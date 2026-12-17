package oci8

import (
	"context"
	"database/sql"
	"errors"
	"io/ioutil"
	"log"
	"reflect"
	"regexp"
	"strconv"
	"sync"
	"time"
	"unsafe"

	"github.com/mattn/go-oci8/internal/oci"
)

const (
	useOCISessionBegin = true
	sizeOfNilPointer   = unsafe.Sizeof(unsafe.Pointer(nil))
)

type (
	// DSN is Oracle Data Source Name
	DSN struct {
		Connect              string
		Username             string
		Password             string
		prefetchRows         ub4
		prefetchMemory       ub4
		timeLocation         *time.Location
		transactionMode      ub4
		enableQMPlaceholders bool
		operationMode        ub4
		stmtCacheSize        ub4
	}

	// DriverStruct is Oracle driver struct
	DriverStruct struct {
		// Logger is used to log connection ping errors, defaults to discard
		// To log set it to something like: log.New(os.Stderr, "oci8 ", log.Ldate|log.Ltime|log.LUTC|log.Lshortfile)
		Logger *log.Logger
	}

	// Connector is the sql driver connector
	Connector struct {
		// Logger is used to log connection ping errors
		Logger *log.Logger

		dsnString string
	}

	// Conn is Oracle connection
	Conn struct {
		svc                  *oci.OCISvcCtx
		srv                  *oci.OCIServer
		env                  *oci.OCIEnv
		errHandle            *oci.OCIError
		usrSession           *oci.OCISession
		txHandle             *oci.OCITrans
		prefetchRows         ub4
		prefetchMemory       ub4
		transactionMode      ub4
		operationMode        ub4
		stmtCacheSize        ub4
		inTransaction        bool
		enableQMPlaceholders bool
		closed               bool
		timeLocation         *time.Location
		logger               *log.Logger
	}

	// Tx is Oracle transaction
	Tx struct {
		conn *Conn
	}

	// Stmt is Oracle statement
	Stmt struct {
		conn        *Conn
		stmt        *oci.OCIStmt
		closed      bool
		ctx         context.Context
		cacheKey    string // if statement caching is enabled, this is the key for this statement into the cache
		releaseMode ub4
	}

	// Rows is Oracle rows
	Rows struct {
		stmt    *Stmt
		defines []defineStruct
		closed  bool
	}

	// Result is Oracle result
	Result struct {
		rowsAffected    int64
		rowsAffectedErr error
		rowid           string
		rowidErr        error
		lastInsertID    int64 // id handed out by LastInsertId, 0 if none yet
		stmt            *Stmt
	}

	defineStruct struct {
		name         string
		dataType     ub2
		pbuf         unsafe.Pointer
		maxSize      sb4
		length       *ub2
		indicator    *sb2
		defineHandle *oci.OCIDefine
		subDefines   []defineStruct
	}

	bindStruct struct {
		dataType   ub2
		pbuf       unsafe.Pointer
		maxSize    sb4
		length     *ub2
		indicator  *sb2
		bindHandle *oci.OCIBind
		out        sql.Out
	}
)

var (
	// ErrOCIInvalidHandle is OCI_INVALID_HANDLE
	ErrOCIInvalidHandle = errors.New("OCI_INVALID_HANDLE")
	// ErrOCISuccessWithInfo is OCI_SUCCESS_WITH_INFO
	ErrOCISuccessWithInfo = errors.New("OCI_SUCCESS_WITH_INFO")
	// ErrOCIReservedForIntUse is OCI_RESERVED_FOR_INT_USE
	ErrOCIReservedForIntUse = errors.New("OCI_RESERVED_FOR_INT_USE")
	// ErrOCINoData is OCI_NO_DATA
	ErrOCINoData = errors.New("OCI_NO_DATA")
	// ErrOCINeedData is OCI_NEED_DATA
	ErrOCINeedData = errors.New("OCI_NEED_DATA")
	// ErrOCIStillExecuting is OCI_STILL_EXECUTING
	ErrOCIStillExecuting = errors.New("OCI_STILL_EXECUTING")

	// ErrNoRowid is result has no rowid
	ErrNoRowid = errors.New("result has no rowid")

	phre           = regexp.MustCompile(`\?`)
	defaultCharset = ub2(0)

	typeNil       = reflect.TypeOf(nil)
	typeString    = reflect.TypeOf("a")
	typeSliceByte = reflect.TypeOf([]byte{})
	typeInt64     = reflect.TypeOf(int64(1))
	typeFloat64   = reflect.TypeOf(float64(1))
	typeTime      = reflect.TypeOf(time.Time{})

	// Driver is the sql driver
	Driver = &DriverStruct{
		Logger: log.New(ioutil.Discard, "", 0),
	}

	timeLocations []*time.Location

	ociInitOnce sync.Once
	ociInitErr  error
)

// initOCI loads the OCI library (purego backend) and looks up the AL32UTF8
// charset id. It runs once, on the first connection.
func initOCI() error {
	ociInitOnce.Do(func() {
		if ociInitErr = oci.Load(); ociInitErr != nil {
			return
		}

		// set defaultCharset to AL32UTF8
		var envP *oci.OCIEnv
		if oci.OCIEnvCreate(&envP, oci.OCI_DEFAULT, nil, nil, nil, nil, 0, nil) != oci.OCI_SUCCESS {
			ociInitErr = errors.New("OCIEnvCreate error")
			return
		}
		nlsLang := cString("AL32UTF8")
		defaultCharset = oci.OCINlsCharSetNameToId(unsafe.Pointer(envP), (*oci.OraText)(nlsLang))
		oci.Free(unsafe.Pointer(nlsLang))
		oci.OCIHandleFree(unsafe.Pointer(envP), oci.OCI_HTYPE_ENV)
	})
	return ociInitErr
}

func init() {
	sql.Register("oci8", Driver)

	// build timeLocations: GMT -12 to 14
	timeLocationNames := []string{"Etc/GMT+12", "Pacific/Pago_Pago", // -12 to -11
		"Pacific/Honolulu", "Pacific/Gambier", "Pacific/Pitcairn", "America/Phoenix", "America/Costa_Rica", // -10 to -6
		"America/Panama", "America/Puerto_Rico", "America/Punta_Arenas", "America/Noronha", "Atlantic/Cape_Verde", // -5 to -1
		"GMT",                                                                         // 0
		"Africa/Lagos", "Africa/Cairo", "Europe/Moscow", "Asia/Dubai", "Asia/Karachi", // 1 to 5
		"Asia/Dhaka", "Asia/Jakarta", "Asia/Shanghai", "Asia/Tokyo", "Australia/Brisbane", // 6 to 10
		"Pacific/Noumea", "Asia/Anadyr", "Pacific/Enderbury", "Pacific/Kiritimati", // 11 to 14
	}
	var err error
	timeLocations = make([]*time.Location, len(timeLocationNames))
	for i := 0; i < len(timeLocations); i++ {
		timeLocations[i], err = time.LoadLocation(timeLocationNames[i])
		if err != nil {
			name := "GMT"
			if i < 12 {
				name += strconv.FormatInt(int64(i-12), 10)
			} else if i > 12 {
				name += "+" + strconv.FormatInt(int64(i-12), 10)
			}
			timeLocations[i] = time.FixedZone(name, 3600*(i-12))
		}
	}
}

/*
OCI Documentation Notes

Datatypes:
https://docs.oracle.com/en/database/oracle/oracle-database/12.2/lnoci/data-types.html

Handle and Descriptor Attributes:
https://docs.oracle.com/en/database/oracle/oracle-database/12.2/lnoci/handle-and-descriptor-attributes.html

OCI Function Server Round Trips:
https://docs.oracle.com/en/database/oracle/oracle-database/12.2/lnoci/oci-function-server-round-trips.html

OCI examples:
https://github.com/alexeyvo/oracle_oci_examples

Oracle datatypes:
https://ss64.com/ora/syntax-datatypes.html
*/

// C scalar types used with OCI.
type (
	ub1    = oci.Ub1
	sb1    = oci.Sb1
	ub2    = oci.Ub2
	sb2    = oci.Sb2
	ub4    = oci.Ub4
	sb4    = oci.Sb4
	sb8    = oci.Sb8
	oraub8 = oci.Oraub8
	sword  = oci.Sword
)
