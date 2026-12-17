// Package oci provides the subset of the Oracle Call Interface used by go-oci8.
//
// The OCI shared library is loaded at run time with purego, so no C compiler
// or Oracle SDK headers are needed to build.
package oci

import "unsafe"

// C scalar types used by OCI.
type (
	Ub1     = uint8
	Sb1     = int8
	Ub2     = uint16
	Sb2     = int16
	Ub4     = uint32
	Sb4     = int32
	Sb8     = int64
	Oraub8  = uint64
	Sword   = int32
	Uword   = uint32
	Boolean = int32
	OraText = byte
)

// Opaque OCI handle and descriptor types.
type (
	OCIEnv        struct{ _ [0]byte }
	OCIError      struct{ _ [0]byte }
	OCISvcCtx     struct{ _ [0]byte }
	OCIServer     struct{ _ [0]byte }
	OCISession    struct{ _ [0]byte }
	OCITrans      struct{ _ [0]byte }
	OCIStmt       struct{ _ [0]byte }
	OCIBind       struct{ _ [0]byte }
	OCIDefine     struct{ _ [0]byte }
	OCIParam      struct{ _ [0]byte }
	OCIRowid      struct{ _ [0]byte }
	OCIDateTime   struct{ _ [0]byte }
	OCIInterval   struct{ _ [0]byte }
	OCILobLocator struct{ _ [0]byte }
	OCISnapshot   struct{ _ [0]byte }
)

// OCI constants, generated from oci.h.
const (
	OCI_ATTR_DATA_SIZE       = 1
	OCI_ATTR_DATA_TYPE       = 2
	OCI_ATTR_NAME            = 4
	OCI_ATTR_PARAM_COUNT     = 18
	OCI_ATTR_PASSWORD        = 23
	OCI_ATTR_PRECISION       = 5
	OCI_ATTR_PREFETCH_MEMORY = 13
	OCI_ATTR_PREFETCH_ROWS   = 11
	OCI_ATTR_ROWID           = 19
	OCI_ATTR_ROW_COUNT       = 9
	OCI_ATTR_SCALE           = 6
	OCI_ATTR_SERVER          = 6
	OCI_ATTR_SESSION         = 7
	OCI_ATTR_STMTCACHESIZE   = 176
	OCI_ATTR_STMT_TYPE       = 24
	OCI_ATTR_TRANS           = 8
	OCI_ATTR_USERNAME        = 22
	OCI_COMMIT_ON_SUCCESS    = 32
	OCI_CRED_EXT             = 2
	OCI_CRED_RDBMS           = 1
	OCI_DEFAULT              = 0
	OCI_DTYPE_INTERVAL_DS    = 63
	OCI_DTYPE_INTERVAL_YM    = 62
	OCI_DTYPE_LOB            = 50
	OCI_DTYPE_PARAM          = 53
	OCI_DTYPE_ROWID          = 54
	OCI_DTYPE_TIMESTAMP      = 68
	OCI_DTYPE_TIMESTAMP_LTZ  = 70
	OCI_DTYPE_TIMESTAMP_TZ   = 69
	OCI_DURATION_SESSION     = 10
	OCI_ERROR                = -1
	OCI_FETCH_NEXT           = 2
	OCI_HTYPE_ENV            = 1
	OCI_HTYPE_ERROR          = 2
	OCI_HTYPE_SERVER         = 8
	OCI_HTYPE_SESSION        = 9
	OCI_HTYPE_STMT           = 4
	OCI_HTYPE_SVCCTX         = 3
	OCI_HTYPE_TRANS          = 10
	OCI_INVALID_HANDLE       = -2
	OCI_NEED_DATA            = 99
	OCI_NO_DATA              = 100
	OCI_NTV_SYNTAX           = 1
	OCI_ONE_PIECE            = 0
	OCI_RESERVED_FOR_INT_USE = 200
	OCI_STILL_EXECUTING      = -3123
	OCI_STMT_SELECT          = 1
	OCI_STRLS_CACHE_DELETE   = 16
	OCI_SUCCESS              = 0
	OCI_SUCCESS_WITH_INFO    = 1
	OCI_SYSASM               = 32768
	OCI_SYSDBA               = 2
	OCI_SYSOPER              = 4
	OCI_TEMP_BLOB            = 1
	OCI_TEMP_CLOB            = 2
	OCI_THREADED             = 1
	OCI_TRANS_NEW            = 1
	OCI_TRANS_READONLY       = 256
	OCI_TRANS_READWRITE      = 512
	OCI_TRANS_SERIALIZABLE   = 1024
	SQLCS_IMPLICIT           = 1
	SQLT_AFC                 = 96
	SQLT_AVC                 = 97
	SQLT_BDOUBLE             = 22
	SQLT_BFLOAT              = 21
	SQLT_BIN                 = 23
	SQLT_BLOB                = 113
	SQLT_CHR                 = 1
	SQLT_CLOB                = 112
	SQLT_DAT                 = 12
	SQLT_DATE                = 184
	SQLT_FILE                = 114
	SQLT_FLT                 = 4
	SQLT_IBDOUBLE            = 101
	SQLT_IBFLOAT             = 100
	SQLT_INT                 = 3
	SQLT_INTERVAL_DS         = 190
	SQLT_INTERVAL_YM         = 189
	SQLT_LBI                 = 24
	SQLT_LNG                 = 8
	SQLT_LVB                 = 95
	SQLT_LVC                 = 94
	SQLT_NTY                 = 108
	SQLT_NUM                 = 2
	SQLT_ODT                 = 156
	SQLT_RDD                 = 104
	SQLT_REF                 = 110
	SQLT_RSET                = 116
	SQLT_STR                 = 5
	SQLT_TIMESTAMP           = 187
	SQLT_TIMESTAMP_LTZ       = 232
	SQLT_TIMESTAMP_TZ        = 188
	SQLT_UIN                 = 68
	SQLT_VBI                 = 15
	SQLT_VCS                 = 9
	SQLT_VNU                 = 6
	SQLT_VST                 = 155
	TRUE                     = 1
)

// GoStringN copies n bytes of C memory into a Go string.
func GoStringN(p *byte, n int32) string {
	if p == nil || n <= 0 {
		return ""
	}
	return string(unsafe.Slice(p, n))
}

// GoBytes copies n bytes of C memory into a Go byte slice.
func GoBytes(p unsafe.Pointer, n int32) []byte {
	if p == nil || n <= 0 {
		return []byte{}
	}
	b := make([]byte, n)
	copy(b, unsafe.Slice((*byte)(p), n))
	return b
}

// CString copies s into NUL-terminated C memory, which must be freed with Free.
func CString(s string) *byte {
	p := Malloc(uintptr(len(s) + 1))
	b := unsafe.Slice((*byte)(p), len(s)+1)
	copy(b, s)
	b[len(s)] = 0
	return (*byte)(p)
}
