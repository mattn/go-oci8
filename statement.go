package oci8

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"fmt"
	"strings"
	"time"
	"unsafe"

	"github.com/mattn/go-oci8/internal/oci"
)

// Close closes the statement
func (stmt *Stmt) Close() error {
	if stmt.closed {
		return nil
	}
	stmt.closed = true

	var result sword
	if stmt.cacheKey == "" {
		result = oci.OCIStmtRelease(
			stmt.stmt,           // statement handle
			stmt.conn.errHandle, // error handle
			nil,                 // key to be associated with the statement in the cache
			ub4(0),              // length of the key
			stmt.releaseMode,    // mode
		)
	} else {
		cacheKeyP := cString(stmt.cacheKey)
		defer oci.Free(unsafe.Pointer(cacheKeyP))

		result = oci.OCIStmtRelease(
			stmt.stmt,               // statement handle
			stmt.conn.errHandle,     // error handle
			cacheKeyP,               // key to be associated with the statement in the cache
			ub4(len(stmt.cacheKey)), // length of the key
			stmt.releaseMode,        // mode
		)
	}

	stmt.stmt = nil

	return stmt.conn.getError(result)
}

// NumInput returns the number of input
func (stmt *Stmt) NumInput() int {
	return -1
}

// CheckNamedValue checks a named value
func (stmt *Stmt) CheckNamedValue(namedValue *driver.NamedValue) error {
	switch namedValue.Value.(type) {
	case sql.Out:
		return nil
	}
	return driver.ErrSkip
}

// bindValues binds the values to the stmt
func (stmt *Stmt) bindValues(values []driver.Value, namedValues []driver.NamedValue) ([]bindStruct, error) {
	if len(values) == 0 && len(namedValues) == 0 {
		return nil, nil
	}

	var err error
	var binds []bindStruct
	var useValues bool
	count := len(namedValues)
	if count == 0 {
		useValues = true
		count = len(values)
	}

	for i := 0; i < count; i++ {
		if stmt.ctx.Err() != nil {
			freeBinds(binds)
			return nil, stmt.ctx.Err()
		}

		var valueInterface interface{}
		var sbind bindStruct
		sbind.length = (*ub2)(oci.Malloc(2))
		*sbind.length = 0
		sbind.indicator = (*sb2)(oci.Malloc(2))
		*sbind.indicator = 0

		if useValues {
			valueInterface = values[i]
		} else {
			valueInterface = namedValues[i].Value
		}

		var isOut bool
		var isNill bool
		sbind.out, isOut = valueInterface.(sql.Out)
		if isOut {
			valueInterface, err = driver.DefaultParameterConverter.ConvertValue(sbind.out.Dest)
			if err != nil {
				binds = append(binds, sbind)
				freeBinds(binds)
				return nil, err
			}
			switch valueInterface.(type) {
			case nil:
				isNill = true
				valueInterface = sbind.out.Dest
				switch valueInterface.(type) {
				case *sql.NullBool:
					valueInterface = false
				case *sql.NullFloat64:
					valueInterface = float64(0)
				case *sql.NullInt64:
					valueInterface = int64(0)
				case *sql.NullString:
					valueInterface = ""
				}
			}
		}

		switch value := valueInterface.(type) {

		case nil:
			sbind.dataType = oci.SQLT_AFC
			sbind.pbuf = nil
			sbind.maxSize = 0
			*sbind.indicator = -1 // set to null

		case []byte:
			if isOut {

				if len(value) > 32767 {
					var lobP *unsafe.Pointer
					lobP, _, err = stmt.conn.ociDescriptorAlloc(oci.OCI_DTYPE_LOB, 0)
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
					sbind.dataType = oci.SQLT_BLOB
					sbind.pbuf = unsafe.Pointer(lobP)
					sbind.maxSize = sb4(sizeOfNilPointer)
					*sbind.length = ub2(sizeOfNilPointer)
					lobLocator := (**oci.OCILobLocator)(sbind.pbuf)
					err = stmt.conn.ociLobCreateTemporary(*lobLocator, oci.SQLCS_IMPLICIT, oci.OCI_TEMP_BLOB)
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
					err = stmt.conn.ociLobWrite(*lobLocator, oci.SQLCS_IMPLICIT, value)
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
				} else {
					sbind.dataType = oci.SQLT_BIN
					sbind.pbuf = unsafe.Pointer(cByteN(value, 32768))
					sbind.maxSize = 32767
					if sbind.out.In && !isNill {
						*sbind.length = ub2(len(value))
					} else {
						*sbind.indicator = -1 // set to null
					}
				}

			} else {

				if len(value) > 32767 {
					var lobP *unsafe.Pointer
					lobP, _, err = stmt.conn.ociDescriptorAlloc(oci.OCI_DTYPE_LOB, 0)
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
					sbind.dataType = oci.SQLT_BLOB
					sbind.pbuf = unsafe.Pointer(lobP)
					sbind.maxSize = sb4(sizeOfNilPointer)
					*sbind.length = ub2(sizeOfNilPointer)
					lobLocator := (**oci.OCILobLocator)(sbind.pbuf)
					err = stmt.conn.ociLobCreateTemporary(*lobLocator, oci.SQLCS_IMPLICIT, oci.OCI_TEMP_BLOB)
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
					err = stmt.conn.ociLobWrite(*lobLocator, oci.SQLCS_IMPLICIT, value)
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
				} else {
					sbind.dataType = oci.SQLT_BIN
					sbind.pbuf = unsafe.Pointer(cByte(value))
					sbind.maxSize = sb4(len(value))
					*sbind.length = ub2(len(value))
				}

			}

		case time.Time:
			sbind.dataType = oci.SQLT_TIMESTAMP_TZ
			sbind.maxSize = sb4(sizeOfNilPointer)
			*sbind.length = ub2(sizeOfNilPointer)

			dateTimePP, err := stmt.conn.timeToOCIDateTime(&value)
			if err != nil {
				freeBinds(binds)
				return nil, fmt.Errorf("timeToOCIDateTime for column %v - error: %v", i, err)
			}

			sbind.pbuf = unsafe.Pointer(dateTimePP)

		case string:
			if isOut {

				if len(value) > 32767 {
					var lobP *unsafe.Pointer
					lobP, _, err = stmt.conn.ociDescriptorAlloc(oci.OCI_DTYPE_LOB, 0)
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
					sbind.dataType = oci.SQLT_CLOB
					sbind.pbuf = unsafe.Pointer(lobP)
					sbind.maxSize = sb4(sizeOfNilPointer)
					*sbind.length = ub2(sizeOfNilPointer)
					lobLocator := (**oci.OCILobLocator)(sbind.pbuf)
					err = stmt.conn.ociLobCreateTemporary(*lobLocator, oci.SQLCS_IMPLICIT, oci.OCI_TEMP_CLOB)
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
					err = stmt.conn.ociLobWrite(*lobLocator, oci.SQLCS_IMPLICIT, []byte(value))
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
				} else {
					sbind.dataType = oci.SQLT_CHR
					sbind.pbuf = unsafe.Pointer(cStringN(value, 32768))
					sbind.maxSize = 32767
					if sbind.out.In && !isNill {
						*sbind.length = ub2(len(value))
					} else {
						*sbind.indicator = -1 // set to null
					}
				}

			} else {

				if len(value) > 32767 {
					var lobP *unsafe.Pointer
					lobP, _, err = stmt.conn.ociDescriptorAlloc(oci.OCI_DTYPE_LOB, 0)
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
					sbind.dataType = oci.SQLT_CLOB
					sbind.pbuf = unsafe.Pointer(lobP)
					sbind.maxSize = sb4(sizeOfNilPointer)
					*sbind.length = ub2(sizeOfNilPointer)
					lobLocator := (**oci.OCILobLocator)(sbind.pbuf)
					err = stmt.conn.ociLobCreateTemporary(*lobLocator, oci.SQLCS_IMPLICIT, oci.OCI_TEMP_CLOB)
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
					err = stmt.conn.ociLobWrite(*lobLocator, oci.SQLCS_IMPLICIT, []byte(value))
					if err != nil {
						freeBinds(binds)
						return nil, err
					}
				} else {
					// Bind with a fixed buffer size instead of len(value). Oracle
					// picks a child cursor by bind length bucket (32, 128, 2000,
					// 4000, ...). When sessions concurrently re-execute the same
					// statement with growing lengths, the server can describe a
					// select-list item that comes from the bind (select :1, upper(:1))
					// using the smaller bucket and truncate the value to 32 or 128
					// bytes. A constant size keeps every execution in one bucket.
					size := 4000
					if len(value) > size {
						size = 32767
					}
					sbind.dataType = oci.SQLT_AFC
					sbind.pbuf = unsafe.Pointer(cStringN(value, size+1))
					sbind.maxSize = sb4(size)
					*sbind.length = ub2(len(value))
				}

			}

		case int, int8, int16, int32, int64, uint, uint8, uint16, uint32, uint64, uintptr:
			var intValue int64
			switch v := value.(type) {
			case int:
				intValue = int64(v)
			case int8:
				intValue = int64(v)
			case int16:
				intValue = int64(v)
			case int32:
				intValue = int64(v)
			case int64:
				intValue = v
			case uint:
				intValue = int64(v)
			case uint8:
				intValue = int64(v)
			case uint16:
				intValue = int64(v)
			case uint32:
				intValue = int64(v)
			case uint64:
				intValue = int64(v)
			case uintptr:
				intValue = int64(v)
			}
			sbind.dataType = oci.SQLT_INT
			sbind.pbuf = cInt64(intValue)
			sbind.maxSize = 8
			*sbind.length = 8
			if isOut && sbind.out.In && isNill {
				*sbind.indicator = -1 // set to null
			}

		case float32, float64:
			var floatValue float64
			switch v := value.(type) {
			case float32:
				floatValue = float64(v)
			case float64:
				floatValue = v
			}
			sbind.dataType = oci.SQLT_BDOUBLE
			sbind.pbuf = cFloat64(floatValue)
			sbind.maxSize = 8
			*sbind.length = 8
			if isOut && sbind.out.In && isNill {
				*sbind.indicator = -1 // set to null
			}

		case bool: // oracle does not have bool, handle as 0/1 int
			sbind.dataType = oci.SQLT_INT
			if value {
				sbind.pbuf = unsafe.Pointer(cByte([]byte{1}))
			} else {
				sbind.pbuf = unsafe.Pointer(cByte([]byte{0}))
			}
			sbind.maxSize = 1
			*sbind.length = 1
			if isOut && sbind.out.In && isNill {
				*sbind.indicator = -1 // set to null
			}

		default:
			if isOut {
				// TODO: should this error instead of setting to null?
				sbind.dataType = oci.SQLT_AFC
				sbind.pbuf = nil
				sbind.maxSize = 0
				*sbind.length = 0
				*sbind.indicator = -1 // set to null
			} else {
				d := fmt.Sprintf("%v", value)
				sbind.dataType = oci.SQLT_AFC
				sbind.pbuf = unsafe.Pointer(oci.CString(d))
				sbind.maxSize = sb4(len(d))
				*sbind.length = ub2(len(d))
			}
		}

		// add to binds now so if error will be freed by freeBinds call
		binds = append(binds, sbind)

		if useValues || len(namedValues[i].Name) < 1 {
			err = stmt.ociBindByPos(ub4(i+1), &sbind)
			// TODO: should we use namedValues[i]Ordinal?
		} else {
			err = stmt.ociBindByName([]byte(":"+namedValues[i].Name), &sbind)
		}
		if err != nil {
			freeBinds(binds)
			return nil, err
		}

	}

	return binds, nil
}

// Query runs a query
func (stmt *Stmt) Query(values []driver.Value) (driver.Rows, error) {
	stmt.ctx = context.Background()
	binds, err := stmt.bindValues(values, nil)
	if err != nil {
		return nil, err
	}

	return stmt.query(binds)
}

// QueryContext runs a query with context
func (stmt *Stmt) QueryContext(ctx context.Context, namedValues []driver.NamedValue) (driver.Rows, error) {
	stmt.ctx = ctx
	binds, err := stmt.bindValues(nil, namedValues)
	if err != nil {
		return nil, err
	}

	return stmt.query(binds)
}

// query runs a query with context
func (stmt *Stmt) query(binds []bindStruct) (driver.Rows, error) {
	defer freeBinds(binds)

	var stmtType ub2
	_, err := stmt.ociAttrGet(unsafe.Pointer(&stmtType), oci.OCI_ATTR_STMT_TYPE)
	if err != nil {
		return nil, err
	}

	iter := ub4(1)
	if stmtType == oci.OCI_STMT_SELECT {
		iter = 0
	}

	if stmt.conn.prefetchRows != 1 {
		prefetchRows := stmt.conn.prefetchRows
		// OCI_ATTR_PREFETCH_ROWS sets the number of top level rows to be prefetched. The default value is 1 row. Value of 0 seems to mean only prefetch memory size limits the number of rows to prefetch.
		err = stmt.conn.ociAttrSet(unsafe.Pointer(stmt.stmt), oci.OCI_HTYPE_STMT, unsafe.Pointer(&prefetchRows), 0, oci.OCI_ATTR_PREFETCH_ROWS)
		if err != nil {
			return nil, err
		}
	}

	if stmt.conn.prefetchMemory > 0 {
		prefetchMemory := stmt.conn.prefetchMemory
		// OCI_ATTR_PREFETCH_MEMORY sets the memory level for top level rows to be prefetched. Rows up to the specified top level row count are fetched if it occupies no more than the specified memory usage limit.
		// The default value is 0, which means that memory size is not included in computing the number of rows to prefetch.
		err = stmt.conn.ociAttrSet(unsafe.Pointer(stmt.stmt), oci.OCI_HTYPE_STMT, unsafe.Pointer(&prefetchMemory), 0, oci.OCI_ATTR_PREFETCH_MEMORY)
		if err != nil {
			return nil, err
		}
	}

	mode := ub4(oci.OCI_DEFAULT)
	if !stmt.conn.inTransaction {
		mode = mode | oci.OCI_COMMIT_ON_SUCCESS
	}

	if stmt.ctx.Err() != nil {
		return nil, stmt.ctx.Err()
	}

	done := stmt.conn.ociBreakOnDone(stmt.ctx)
	err = stmt.ociStmtExecute(iter, mode)
	closeDone(done)
	if err != nil && err != ErrOCISuccessWithInfo {
		return nil, err
	}

	var defines []defineStruct
	defines, err = stmt.makeDefines()
	if err != nil {
		return nil, err
	}

	if stmt.ctx.Err() != nil {
		freeDefines(defines)
		return nil, stmt.ctx.Err()
	}

	rows := &Rows{
		stmt:    stmt,
		defines: defines,
	}

	return rows, nil
}

func (stmt *Stmt) makeDefines() ([]defineStruct, error) {
	var paramCountUb4 ub4 // number of columns in the select-list
	_, err := stmt.ociAttrGet(unsafe.Pointer(&paramCountUb4), oci.OCI_ATTR_PARAM_COUNT)
	if err != nil {
		return nil, err
	}
	paramCount := int(paramCountUb4)

	defines := make([]defineStruct, paramCount)

	for i := 0; i < paramCount; i++ {
		if stmt.ctx.Err() != nil {
			freeDefines(defines)
			return nil, stmt.ctx.Err()
		}

		var param *oci.OCIParam
		param, err = stmt.ociParamGet(ub4(i + 1))
		if err != nil {
			freeDefines(defines)
			return nil, err
		}
		defer oci.OCIDescriptorFree(unsafe.Pointer(param), oci.OCI_DTYPE_PARAM)

		var dataType ub2 // external datatype of the column: https://docs.oracle.com/cd/E11882_01/appdev.112/e10646/oci03typ.htm#CEGIEEJI
		_, err = stmt.conn.ociAttrGet(param, unsafe.Pointer(&dataType), oci.OCI_ATTR_DATA_TYPE)
		if err != nil {
			freeDefines(defines)
			return nil, err
		}

		var columnName *oci.OraText // name of the column
		var size ub4
		size, err = stmt.conn.ociAttrGet(param, unsafe.Pointer(&columnName), oci.OCI_ATTR_NAME)
		if err != nil {
			freeDefines(defines)
			return nil, err
		}
		defines[i].name = cGoStringN(columnName, int(size))

		var maxSize ub4 // Maximum size in bytes of the external data for the column. This can affect conversion buffer sizes.
		_, err = stmt.conn.ociAttrGet(param, unsafe.Pointer(&maxSize), oci.OCI_ATTR_DATA_SIZE)
		if err != nil {
			freeDefines(defines)
			return nil, err
		}

		defines[i].length = (*ub2)(oci.Malloc(2))
		*defines[i].length = 0
		defines[i].indicator = (*sb2)(oci.Malloc(2))
		*defines[i].indicator = 0

		// switch on dataType
		switch dataType {

		case oci.SQLT_AFC, oci.SQLT_CHR, oci.SQLT_VCS, oci.SQLT_AVC:
			defines[i].dataType = oci.SQLT_AFC
			// For a database with character set to ZHS16GBK the OCI C driver does not seem to report the correct max size, not sure exactly why.
			// Doubling the max size of the buffer seems to fix the issue, not sure if there is a better fix.
			defines[i].maxSize = sb4(maxSize * 2)
			defines[i].pbuf = oci.Malloc(uintptr(defines[i].maxSize))

		case oci.SQLT_BIN:
			defines[i].dataType = oci.SQLT_BIN
			defines[i].maxSize = sb4(maxSize)
			defines[i].pbuf = oci.Malloc(uintptr(defines[i].maxSize))

		case oci.SQLT_NUM:
			var precision sb2 // the precision
			_, err = stmt.conn.ociAttrGet(param, unsafe.Pointer(&precision), oci.OCI_ATTR_PRECISION)
			if err != nil {
				freeDefines(defines)
				return nil, err
			}

			var scale sb1 // the scale (number of digits to the right of the decimal point)
			_, err = stmt.conn.ociAttrGet(param, unsafe.Pointer(&scale), oci.OCI_ATTR_SCALE)
			if err != nil {
				freeDefines(defines)
				return nil, err
			}

			// The precision of numeric type attributes. If the precision is nonzero and scale is -127, then it is a FLOAT;
			// otherwise, it is a NUMBER(precision, scale).
			// When precision is 0, NUMBER(precision, scale) can be represented simply as NUMBER.
			// https://docs.oracle.com/cd/E11882_01/appdev.112/e10646/oci06des.htm#LNOCI16458

			// note that select sum and count both return as precision == 0 && scale == 0 so use float64 (SQLT_BDOUBLE) to handle both

			if (precision == 0 && scale == 0) || scale > 0 || scale == -127 {
				defines[i].dataType = oci.SQLT_BDOUBLE
				defines[i].maxSize = 8
				defines[i].pbuf = oci.Malloc(uintptr(defines[i].maxSize))
			} else {
				defines[i].dataType = oci.SQLT_INT
				defines[i].maxSize = 8
				defines[i].pbuf = oci.Malloc(uintptr(defines[i].maxSize))
			}

		case oci.SQLT_INT:
			defines[i].dataType = oci.SQLT_INT
			defines[i].maxSize = 8
			defines[i].pbuf = oci.Malloc(uintptr(defines[i].maxSize))

		case oci.SQLT_BDOUBLE, oci.SQLT_IBDOUBLE, oci.SQLT_BFLOAT, oci.SQLT_IBFLOAT:
			defines[i].dataType = oci.SQLT_BDOUBLE
			defines[i].maxSize = 8
			defines[i].pbuf = oci.Malloc(uintptr(defines[i].maxSize))

		case oci.SQLT_LNG:
			defines[i].dataType = oci.SQLT_LNG
			defines[i].maxSize = 4000
			defines[i].pbuf = oci.Malloc(uintptr(defines[i].maxSize))

		case oci.SQLT_CLOB, oci.SQLT_BLOB:
			defines[i].dataType = dataType
			defines[i].maxSize = sb4(sizeOfNilPointer)
			var lobP *unsafe.Pointer
			lobP, _, err = stmt.conn.ociDescriptorAlloc(oci.OCI_DTYPE_LOB, 0)
			if err != nil {
				freeDefines(defines)
				return nil, err
			}
			defines[i].pbuf = unsafe.Pointer(lobP)

		case oci.SQLT_TIMESTAMP, oci.SQLT_DAT:
			defines[i].dataType = oci.SQLT_TIMESTAMP
			defines[i].maxSize = sb4(sizeOfNilPointer)
			var timestampP *unsafe.Pointer
			timestampP, _, err = stmt.conn.ociDescriptorAlloc(oci.OCI_DTYPE_TIMESTAMP, 0)
			if err != nil {
				freeDefines(defines)
				return nil, err
			}
			defines[i].pbuf = unsafe.Pointer(timestampP)

		case oci.SQLT_TIMESTAMP_TZ, oci.SQLT_TIMESTAMP_LTZ:
			defines[i].dataType = oci.SQLT_TIMESTAMP_TZ
			defines[i].maxSize = sb4(sizeOfNilPointer)
			var timestampP *unsafe.Pointer
			timestampP, _, err = stmt.conn.ociDescriptorAlloc(oci.OCI_DTYPE_TIMESTAMP_TZ, 0)
			if err != nil {
				freeDefines(defines)
				return nil, err
			}
			defines[i].pbuf = unsafe.Pointer(timestampP)

		case oci.SQLT_INTERVAL_DS:
			defines[i].dataType = oci.SQLT_INTERVAL_DS
			defines[i].maxSize = sb4(sizeOfNilPointer)
			var intervalP *unsafe.Pointer
			intervalP, _, err = stmt.conn.ociDescriptorAlloc(oci.OCI_DTYPE_INTERVAL_DS, 0)
			if err != nil {
				freeDefines(defines)
				return nil, err
			}
			defines[i].pbuf = unsafe.Pointer(intervalP)

		case oci.SQLT_INTERVAL_YM:
			defines[i].dataType = oci.SQLT_INTERVAL_YM
			defines[i].maxSize = sb4(sizeOfNilPointer)
			var intervalP *unsafe.Pointer
			intervalP, _, err = stmt.conn.ociDescriptorAlloc(oci.OCI_DTYPE_INTERVAL_YM, 0)
			if err != nil {
				freeDefines(defines)
				return nil, err
			}
			defines[i].pbuf = unsafe.Pointer(intervalP)

		case oci.SQLT_RDD: // rowid
			defines[i].dataType = oci.SQLT_AFC
			defines[i].maxSize = 40
			defines[i].pbuf = oci.Malloc(uintptr(defines[i].maxSize))

		case oci.SQLT_RSET: // ref cursor
			defines[i].dataType = dataType
			defines[i].maxSize = sb4(sizeOfNilPointer)
			var stmtP *unsafe.Pointer
			stmtP, _, err = stmt.conn.ociHandleAlloc(oci.OCI_HTYPE_STMT, 0)
			if err != nil {
				freeDefines(defines)
				return nil, err
			}
			defines[i].pbuf = unsafe.Pointer(stmtP)

		default:
			defines[i].dataType = oci.SQLT_AFC
			defines[i].maxSize = sb4(maxSize)
			defines[i].pbuf = oci.Malloc(uintptr(defines[i].maxSize))
		}

		result := oci.OCIDefineByPos(
			stmt.stmt,                            // statement handle
			&defines[i].defineHandle,             // pointer to a pointer to a define handle. If NULL, this call implicitly allocates the define handle.
			stmt.conn.errHandle,                  // error handle
			ub4(i+1),                             // position of this value in the select list. Positions are 1-based and are numbered from left to right.
			defines[i].pbuf,                      // pointer to a buffer
			defines[i].maxSize,                   // size of each valuep buffer in bytes
			defines[i].dataType,                  // datatype
			unsafe.Pointer(defines[i].indicator), // pointer to an indicator variable or array
			defines[i].length,                    // pointer to array of length of data fetched
			nil,                                  // pointer to array of column-level return codes
			oci.OCI_DEFAULT,                      // mode - OCI_DEFAULT - This is the default mode.
		)
		if result != oci.OCI_SUCCESS {
			freeDefines(defines)
			return nil, stmt.conn.getError(result)
		}
	}

	return defines, nil
}

// getRowid returns the rowid
func (stmt *Stmt) getRowid() (string, error) {
	rowidP, _, err := stmt.conn.ociDescriptorAlloc(oci.OCI_DTYPE_ROWID, 0)
	if err != nil {
		return "", err
	}
	defer oci.OCIDescriptorFree(*rowidP, oci.OCI_DTYPE_ROWID)

	// OCI_ATTR_ROWID returns the ROWID descriptor allocated with OCIDescriptorAlloc()
	_, err = stmt.ociAttrGet(*rowidP, oci.OCI_ATTR_ROWID)
	if err != nil {
		return "", err
	}

	rowid := cStringN("", 18)
	defer oci.Free(unsafe.Pointer(rowid))
	rowidLength := ub2(18)
	result := oci.OCIRowidToChar((*oci.OCIRowid)(*rowidP), rowid, &rowidLength, stmt.conn.errHandle)
	err = stmt.conn.getError(result)
	if err != nil {
		return "", err
	}

	return cGoStringN(rowid, int(rowidLength)), nil
}

// rowsAffected returns the number of rows affected
func (stmt *Stmt) rowsAffected() (int64, error) {
	var rowCount ub4 // Number of rows processed so far after SELECT statements. For INSERT, UPDATE, and DELETE statements, it is the number of rows processed by the most recent statement. The default value is 1.
	_, err := stmt.ociAttrGet(unsafe.Pointer(&rowCount), oci.OCI_ATTR_ROW_COUNT)
	if err != nil {
		return -1, err
	}
	return int64(rowCount), nil
}

// Exec runs an exec query
func (stmt *Stmt) Exec(values []driver.Value) (driver.Result, error) {
	stmt.ctx = context.Background()
	binds, err := stmt.bindValues(values, nil)
	if err != nil {
		return nil, err
	}

	return stmt.exec(binds)
}

// ExecContext run a exec query with context
func (stmt *Stmt) ExecContext(ctx context.Context, namedValues []driver.NamedValue) (driver.Result, error) {
	stmt.ctx = ctx
	binds, err := stmt.bindValues(nil, namedValues)
	if err != nil {
		return nil, err
	}

	return stmt.exec(binds)
}

func (stmt *Stmt) exec(binds []bindStruct) (driver.Result, error) {
	defer freeBinds(binds)

	mode := ub4(oci.OCI_DEFAULT)
	if stmt.conn.inTransaction == false {
		mode = mode | oci.OCI_COMMIT_ON_SUCCESS
	}

	if stmt.ctx.Err() != nil {
		return nil, stmt.ctx.Err()
	}

	done := stmt.conn.ociBreakOnDone(stmt.ctx)
	err := stmt.ociStmtExecute(1, mode)
	closeDone(done)
	if err != nil && err != ErrOCISuccessWithInfo {
		return nil, err
	}

	result := Result{stmt: stmt}

	result.rowsAffected, result.rowsAffectedErr = stmt.rowsAffected()
	if result.rowsAffectedErr != nil || result.rowsAffected < 1 {
		result.rowidErr = ErrNoRowid
	} else {
		result.rowid, result.rowidErr = stmt.getRowid()
	}

	err = stmt.outputBoundParameters(binds)
	if err != nil {
		return nil, err
	}

	return &result, nil
}

// outputBoundParameters sets bound parameters
func (stmt *Stmt) outputBoundParameters(binds []bindStruct) error {
	var err error

	for i, bind := range binds {
		if bind.pbuf != nil {
			switch dest := bind.out.Dest.(type) {

			case *string:
				switch {
				case *bind.indicator > 0: // indicator variable is the actual length before truncation
					spaces := int(*bind.indicator) - int(*bind.length)
					if spaces < 0 {
						return fmt.Errorf("spaces less than 0 for column %v", i)
					}
					*dest = oci.GoStringN((*byte)(bind.pbuf), int32(*bind.length)) + strings.Repeat(" ", spaces)
				case *bind.indicator == 0: // Normal
					if bind.dataType == oci.SQLT_CLOB {
						lobLocator := (**oci.OCILobLocator)(bind.pbuf)
						var buffer []byte
						buffer, err = stmt.conn.ociLobRead(*lobLocator, oci.SQLCS_IMPLICIT)
						if err != nil {
							return err
						}
						*dest = string(buffer)
					} else {
						*dest = oci.GoStringN((*byte)(bind.pbuf), int32(*bind.length))
					}
				case *bind.indicator == -1: // The selected value is null
					*dest = "" // best attempt at Go nil string
				case *bind.indicator == -2: // Item is greater than the length of the output variable; the item has been truncated.
					*dest = oci.GoStringN((*byte)(bind.pbuf), int32(*bind.length))
					// TODO: should this be an error?
				default:
					return fmt.Errorf("unknown column indicator %d for column %v", *bind.indicator, i)
				}
			case *sql.NullString:
				switch {
				case *bind.indicator > 0: // indicator variable is the actual length before truncation
					spaces := int(*bind.indicator) - int(*bind.length)
					if spaces < 0 {
						return fmt.Errorf("spaces less than 0 for column %v", i)
					}
					dest.String = oci.GoStringN((*byte)(bind.pbuf), int32(*bind.length)) + strings.Repeat(" ", spaces)
					dest.Valid = true
				case *bind.indicator == 0: // Normal
					dest.String = oci.GoStringN((*byte)(bind.pbuf), int32(*bind.length))
					dest.Valid = true
				case *bind.indicator == -1: // The selected value is null
					dest.String = ""
					dest.Valid = false
				case *bind.indicator == -2: // Item is greater than the length of the output variable; the item has been truncated.
					dest.String = oci.GoStringN((*byte)(bind.pbuf), int32(*bind.length))
					dest.Valid = true
					// TODO: should this be an error?
				default:
					return fmt.Errorf("unknown column indicator %d for column %v", *bind.indicator, i)
				}

			case *int:
				*dest = int(getInt64(bind.pbuf))
			case *int64:
				*dest = getInt64(bind.pbuf)
			case *int32:
				*dest = int32(getInt64(bind.pbuf))
			case *int16:
				*dest = int16(getInt64(bind.pbuf))
			case *int8:
				*dest = int8(getInt64(bind.pbuf))
			case *sql.NullInt64:
				if *bind.indicator == -1 {
					dest.Int64 = 0
					dest.Valid = false
				} else {
					dest.Int64 = getInt64(bind.pbuf)
					dest.Valid = true
				}

			case *uint:
				*dest = uint(getUint64(bind.pbuf))
			case *uint64:
				*dest = getUint64(bind.pbuf)
			case *uint32:
				*dest = uint32(getUint64(bind.pbuf))
			case *uint16:
				*dest = uint16(getUint64(bind.pbuf))
			case *uint8:
				*dest = uint8(getUint64(bind.pbuf))
			case *uintptr:
				*dest = uintptr(getUint64(bind.pbuf))

			case *float64:
				*dest = getFloat64(bind.pbuf)
			case *float32:
				// statement is using SQLT_BDOUBLE to bind
				// need to read as float64 because of the 8 bytes
				*dest = float32(getFloat64(bind.pbuf))
			case *sql.NullFloat64:
				if *bind.indicator == -1 {
					dest.Float64 = 0
					dest.Valid = false
				} else {
					dest.Float64 = getFloat64(bind.pbuf)
					dest.Valid = true
				}

			case *time.Time:
				if *bind.indicator == -1 { // the returned value is null
					*dest = time.Time{}
					continue
				}
				aTime, err := stmt.conn.ociDateTimeToTime(*(**oci.OCIDateTime)(bind.pbuf), true)
				if err != nil {
					return fmt.Errorf("ociDateTimeToTime for column %v - error: %v", i, err)
				}
				*dest = *aTime

			case *bool:
				buf := (*[1 << 30]byte)(bind.pbuf)[0:1]
				*dest = buf[0] != 0
			case *sql.NullBool:
				if *bind.indicator == -1 {
					dest.Bool = false
					dest.Valid = false
				} else {
					buf := (*[1 << 30]byte)(bind.pbuf)[0:1]
					dest.Bool = buf[0] != 0
					dest.Valid = true
				}

			case *[]byte:
				switch {
				case *bind.indicator > 0: // indicator variable is the actual length before truncation
					if int(*bind.indicator)-int(*bind.length) < 0 {
						return fmt.Errorf("spaces less than 0 for column %v", i)
					}
					*dest = oci.GoBytes(bind.pbuf, int32(*bind.indicator))
				case *bind.indicator == 0: // Normal
					if bind.dataType == oci.SQLT_BLOB {
						lobLocator := (**oci.OCILobLocator)(bind.pbuf)
						*dest, err = stmt.conn.ociLobRead(*lobLocator, oci.SQLCS_IMPLICIT)
						if err != nil {
							return err
						}
					} else {
						*dest = oci.GoBytes(bind.pbuf, int32(*bind.length))
					}
				case *bind.indicator == -1: // The selected value is null
					*dest = nil
				case *bind.indicator == -2: // Item is greater than the length of the output variable; the item has been truncated.
					*dest = oci.GoBytes(bind.pbuf, int32(*bind.length))
					// TODO: should this be an error?
				default:
					return fmt.Errorf("unknown column indicator %d for column %v", *bind.indicator, i)
				}

			}
		}
	}

	return nil
}

// ociParamGet calls OCIParamGet then returns OCIParam and error.
// OCIDescriptorFree must be called on returned OCIParam.
func (stmt *Stmt) ociParamGet(position ub4) (*oci.OCIParam, error) {
	var paramTemp *oci.OCIParam
	param := &paramTemp

	result := oci.OCIParamGet(
		unsafe.Pointer(stmt.stmt),                // A statement handle or describe handle
		oci.OCI_HTYPE_STMT,                       // Handle type: OCI_HTYPE_STMT, for a statement handle
		stmt.conn.errHandle,                      // An error handle
		(*unsafe.Pointer)(unsafe.Pointer(param)), // A descriptor of the parameter at the position
		position,                                 // Position number in the statement handle or describe handle. A parameter descriptor will be returned for this position.
	)

	err := stmt.conn.getError(result)
	if err != nil {
		return nil, err
	}

	return *param, nil
}

// ociAttrGet calls OCIAttrGet with OCIStmt then returns attribute size and error.
// The attribute value is stored into passed value.
func (stmt *Stmt) ociAttrGet(value unsafe.Pointer, attributeType ub4) (ub4, error) {
	var size ub4

	result := oci.OCIAttrGet(
		unsafe.Pointer(stmt.stmt), // Pointer to a handle type
		oci.OCI_HTYPE_STMT,        // The handle type: OCI_HTYPE_STMT, for a statement handle
		value,                     // Pointer to the storage for an attribute value
		&size,                     // The size of the attribute value
		attributeType,             // The attribute type: https://docs.oracle.com/cd/B19306_01/appdev.102/b14250/ociaahan.htm
		stmt.conn.errHandle,       // An error handle
	)

	return size, stmt.conn.getError(result)
}

// ociBindByName calls OCIBindByName, then returns bind handle and error.
func (stmt *Stmt) ociBindByName(name []byte, bind *bindStruct) error {
	result := oci.OCIBindByName(
		stmt.stmt,                      // The statement handle
		&bind.bindHandle,               // The bind handle that is implicitly allocated by this call. The handle is freed implicitly when the statement handle is deallocated.
		stmt.conn.errHandle,            // An error handle
		(*oci.OraText)(&name[0]),       // The placeholder, specified by its name, that maps to a variable in the statement associated with the statement handle.
		sb4(len(name)),                 // The length of the name specified in placeholder, in number of bytes regardless of the encoding.
		bind.pbuf,                      // The pointer to a data value or an array of data values of type specified in the dty parameter
		bind.maxSize,                   // The maximum size possible in bytes of any data value for this bind variable
		bind.dataType,                  // The data type of the values being bound
		unsafe.Pointer(bind.indicator), // Pointer to an indicator variable or array
		bind.length,                    // lengths are in bytes in general
		nil,                            // Pointer to the array of column-level return codes
		0,                              // A maximum array length parameter
		nil,                            // Current array length parameter
		oci.OCI_DEFAULT,                // The mode. Recommended to set to OCI_DEFAULT, which makes the bind variable have the same encoding as its statement.
	)

	return stmt.conn.getError(result)
}

// ociBindByPos calls OCIBindByPos, then returns bind handle and error.
func (stmt *Stmt) ociBindByPos(position ub4, bind *bindStruct) error {
	result := oci.OCIBindByPos(
		stmt.stmt,                      // The statement handle
		&bind.bindHandle,               // The bind handle that is implicitly allocated by this call. The handle is freed implicitly when the statement handle is deallocated.
		stmt.conn.errHandle,            // An error handle
		position,                       // The placeholder attributes are specified by position if OCIBindByPos() is being called.
		bind.pbuf,                      // An address of a data value or an array of data values
		bind.maxSize,                   // The maximum size possible in bytes of any data value for this bind variable
		bind.dataType,                  // The data type of the values being bound
		unsafe.Pointer(bind.indicator), // Pointer to an indicator variable or array
		bind.length,                    // lengths are in bytes in general
		nil,                            // Pointer to the array of column-level return codes
		0,                              // A maximum array length parameter
		nil,                            // Current array length parameter
		oci.OCI_DEFAULT,                // The mode. Recommended to set to OCI_DEFAULT, which makes the bind variable have the same encoding as its statement.
	)

	return stmt.conn.getError(result)
}

// ociStmtExecute calls OCIStmtExecute
func (stmt *Stmt) ociStmtExecute(iters ub4, mode ub4) error {
	result := oci.OCIStmtExecute(
		stmt.conn.svc,       // Service context handle
		stmt.stmt,           // A statement handle
		stmt.conn.errHandle, // An error handle
		iters,               // For non-SELECT statements, the number of times this statement is executed equals iters - rowoff. For SELECT statements, if iters is nonzero, then defines must have been done for the statement handle.
		0,                   // The starting index from which the data in an array bind is relevant for this multiple row execution
		nil,                 // This parameter is optional. If it is supplied, it must point to a snapshot descriptor of type OCI_DTYPE_SNAP
		nil,                 // This parameter is optional. If it is supplied, it must point to a descriptor of type OCI_DTYPE_SNAP.
		mode,                // The mode: https://docs.oracle.com/cd/E11882_01/appdev.112/e10646/oci17msc001.htm#LNOCI17163
	)

	if stmt.cacheKey != "" && result != oci.OCI_SUCCESS && result != oci.OCI_SUCCESS_WITH_INFO {
		// drop statement from cache for all errors when caching is enabled
		stmt.releaseMode = oci.OCI_STRLS_CACHE_DELETE
	}

	return stmt.conn.getError(result)
}
