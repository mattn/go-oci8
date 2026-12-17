package oci8

import (
	"database/sql/driver"
	"fmt"
	"io"
	"reflect"
	"time"
	"unsafe"

	"github.com/mattn/go-oci8/internal/oci"
)

// Close closes rows
func (rows *Rows) Close() error {
	if rows.closed {
		return nil
	}

	rows.closed = true

	freeDefines(rows.defines)

	return nil
}

// Columns returns column names
func (rows *Rows) Columns() []string {
	names := make([]string, len(rows.defines))
	for i := 0; i < len(rows.defines); i++ {
		names[i] = rows.defines[i].name
	}
	return names
}

// Next gets next row
func (rows *Rows) Next(dest []driver.Value) error {
	if rows.closed {
		return nil
	}

	if rows.stmt.ctx.Err() != nil {
		return rows.stmt.ctx.Err()
	}

	done := rows.stmt.conn.ociBreakOnDone(rows.stmt.ctx)
	result := oci.OCIStmtFetch2(
		rows.stmt.stmt,
		rows.stmt.conn.errHandle,
		1,
		oci.OCI_FETCH_NEXT,
		0,
		oci.OCI_DEFAULT)
	closeDone(done)
	if result == oci.OCI_NO_DATA {
		return io.EOF
	} else if result != oci.OCI_SUCCESS && result != oci.OCI_SUCCESS_WITH_INFO {
		return rows.stmt.conn.getError(result)
	}

	for i := range dest {
		if *rows.defines[i].indicator == -1 { // Null
			dest[i] = nil
			continue
		} else if *rows.defines[i].indicator != 0 {
			return fmt.Errorf("unknown indicator %d for column %s", *rows.defines[i].indicator, rows.defines[i].name)
		}

		switch rows.defines[i].dataType {

		// SQLT_DAT
		case oci.SQLT_DAT: // for test, date are return as timestamp
			buf := (*[1 << 30]byte)(rows.defines[i].pbuf)[0:*rows.defines[i].length]
			// TODO: Handle BCE dates (http://docs.oracle.com/cd/B12037_01/appdev.101/b10779/oci03typ.htm#438305)
			// TODO: Handle timezones (http://docs.oracle.com/cd/B12037_01/appdev.101/b10779/oci03typ.htm#443601)
			dest[i] = time.Date(
				(int(buf[0])-100)*100+(int(buf[1])-100),
				time.Month(int(buf[2])),
				int(buf[3]),
				int(buf[4])-1,
				int(buf[5])-1,
				int(buf[6])-1,
				0,
				rows.stmt.conn.timeLocation)

		// SQLT_BLOB and SQLT_CLOB
		case oci.SQLT_BLOB, oci.SQLT_CLOB:
			lobLocator := (**oci.OCILobLocator)(rows.defines[i].pbuf)
			buffer, err := rows.stmt.conn.ociLobRead(*lobLocator, oci.SQLCS_IMPLICIT)
			if err != nil {
				return err
			}

			// set dest to buffer
			if rows.defines[i].dataType == oci.SQLT_BLOB {
				dest[i] = buffer
			} else {
				dest[i] = string(buffer)
			}

		// SQLT_CHR, SQLT_STR, SQLT_AFC, SQLT_AVC, and SQLT_LNG
		case oci.SQLT_CHR, oci.SQLT_STR, oci.SQLT_AFC, oci.SQLT_AVC, oci.SQLT_LNG:
			dest[i] = oci.GoStringN((*byte)(rows.defines[i].pbuf), int32(*rows.defines[i].length))

		// SQLT_BIN
		case oci.SQLT_BIN: // RAW
			buf := (*[1 << 30]byte)(rows.defines[i].pbuf)[0:*rows.defines[i].length]
			dest[i] = buf

		// SQLT_NUM
		case oci.SQLT_NUM: // NUMBER
			buf := (*[21]byte)(rows.defines[i].pbuf)[0:*rows.defines[i].length]
			dest[i] = buf

		// SQLT_VNU
		case oci.SQLT_VNU: // VARNUM
			buf := (*[22]byte)(rows.defines[i].pbuf)[0:*rows.defines[i].length]
			dest[i] = buf

		// SQLT_INT
		case oci.SQLT_INT: // INT
			dest[i] = getInt64(rows.defines[i].pbuf)

		// SQLT_BDOUBLE
		case oci.SQLT_BDOUBLE: // native double
			dest[i] = getFloat64(rows.defines[i].pbuf)

		// SQLT_TIMESTAMP
		case oci.SQLT_TIMESTAMP:
			aTime, err := rows.stmt.conn.ociDateTimeToTime(*(**oci.OCIDateTime)(rows.defines[i].pbuf), false)
			if err != nil {
				return fmt.Errorf("ociDateTimeToTime for column %v - error: %v", i, err)
			}
			dest[i] = *aTime

		// SQLT_TIMESTAMP_TZ and SQLT_TIMESTAMP_LTZ
		case oci.SQLT_TIMESTAMP_TZ, oci.SQLT_TIMESTAMP_LTZ:
			aTime, err := rows.stmt.conn.ociDateTimeToTime(*(**oci.OCIDateTime)(rows.defines[i].pbuf), true)
			if err != nil {
				return fmt.Errorf("ociDateTimeToTime for column %v - error: %v", i, err)
			}
			dest[i] = *aTime

		// SQLT_INTERVAL_DS
		case oci.SQLT_INTERVAL_DS:
			var days sb4
			var hours sb4
			var minutes sb4
			var seconds sb4
			var fracSeconds sb4
			interval := *(**oci.OCIInterval)(rows.defines[i].pbuf)
			result = oci.OCIIntervalGetDaySecond(
				unsafe.Pointer(rows.stmt.conn.env), // environment handle
				rows.stmt.conn.errHandle,           // error handle
				&days,                              // days
				&hours,                             // hours
				&minutes,                           // minutes
				&seconds,                           // seconds
				&fracSeconds,                       // fractional seconds
				interval,                           // interval
			)
			if result != oci.OCI_SUCCESS {
				return rows.stmt.conn.getError(result)
			}

			dest[i] = (int64(days) * 24 * int64(time.Hour)) + (int64(hours) * int64(time.Hour)) +
				(int64(minutes) * int64(time.Minute)) + (int64(seconds) * int64(time.Second)) + int64(fracSeconds)

		// SQLT_INTERVAL_YM
		case oci.SQLT_INTERVAL_YM:
			var years sb4
			var months sb4
			interval := *(**oci.OCIInterval)(rows.defines[i].pbuf)
			result = oci.OCIIntervalGetYearMonth(
				unsafe.Pointer(rows.stmt.conn.env), // environment handle
				rows.stmt.conn.errHandle,           // error handle
				&years,                             // year
				&months,                            // month
				interval,                           // interval
			)
			if result != oci.OCI_SUCCESS {
				return rows.stmt.conn.getError(result)
			}
			dest[i] = (int64(years) * 12) + int64(months)

		// SQLT_RSET - ref cursor
		case oci.SQLT_RSET:
			stmtP := (**oci.OCIStmt)(rows.defines[i].pbuf)
			subStmt := &Stmt{conn: rows.stmt.conn, stmt: *stmtP, ctx: rows.stmt.ctx, releaseMode: ub4(oci.OCI_DEFAULT)}
			if rows.defines[i].subDefines == nil {
				var err error
				rows.defines[i].subDefines, err = subStmt.makeDefines()
				if err != nil {
					return err
				}
			}
			subRows := &Rows{
				stmt:    subStmt,
				defines: rows.defines[i].subDefines,
			}
			dest[i] = subRows

		// default
		default:
			return fmt.Errorf("Unhandled column type: %d", rows.defines[i].dataType)

		}
	}

	return nil
}

// ColumnTypeDatabaseTypeName implement RowsColumnTypeDatabaseTypeName.
func (rows *Rows) ColumnTypeDatabaseTypeName(i int) string {
	if len(rows.defines) < i+1 {
		return ""
	}

	switch rows.defines[i].dataType {
	case oci.SQLT_CHR:
		return "SQLT_CHR"
	case oci.SQLT_NUM:
		return "SQLT_NUM"
	case oci.SQLT_INT:
		return "SQLT_INT"
	case oci.SQLT_FLT:
		return "SQLT_FLT"
	case oci.SQLT_STR:
		return "SQLT_STR"
	case oci.SQLT_VNU:
		return "SQLT_VNU"
	case oci.SQLT_LNG:
		return "SQLT_LNG"
	case oci.SQLT_VCS:
		return "SQLT_VCS"
	case oci.SQLT_DAT:
		return "SQLT_DAT"
	case oci.SQLT_VBI:
		return "SQLT_VBI"
	case oci.SQLT_BFLOAT:
		return "SQLT_BFLOAT"
	case oci.SQLT_BDOUBLE:
		return "SQLT_BDOUBLE"
	case oci.SQLT_BIN:
		return "SQLT_BIN"
	case oci.SQLT_LBI:
		return "SQLT_LBI"
	case oci.SQLT_UIN:
		return "SQLT_UIN"
	case oci.SQLT_LVC:
		return "SQLT_LVC"
	case oci.SQLT_LVB:
		return "SQLT_LVB"
	case oci.SQLT_AFC:
		return "SQLT_AFC"
	case oci.SQLT_AVC:
		return "SQLT_AVC"
	case oci.SQLT_RDD:
		return "SQLT_RDD"
	case oci.SQLT_NTY:
		return "SQLT_NTY"
	case oci.SQLT_REF:
		return "SQLT_REF"
	case oci.SQLT_CLOB:
		return "SQLT_CLOB"
	case oci.SQLT_BLOB:
		return "SQLT_BLOB"
	case oci.SQLT_FILE:
		return "SQLT_FILE"
	case oci.SQLT_VST:
		return "SQLT_VST"
	case oci.SQLT_ODT:
		return "SQLT_ODT"
	case oci.SQLT_DATE:
		return "SQLT_DATE"
	case oci.SQLT_TIMESTAMP:
		return "SQLT_TIMESTAMP"
	case oci.SQLT_TIMESTAMP_TZ:
		return "SQLT_TIMESTAMP_TZ"
	case oci.SQLT_INTERVAL_YM:
		return "SQLT_INTERVAL_YM"
	case oci.SQLT_INTERVAL_DS:
		return "SQLT_INTERVAL_DS"
	case oci.SQLT_TIMESTAMP_LTZ:
		return "SQLT_TIMESTAMP_LTZ"
	}
	return ""
}

// ColumnTypeLength is returning OCI_ATTR_DATA_SIZE, which is max data size in bytes.
// Note this is not returing length of the column type, like the 20 in FLOAT(20), which is what is normally expected.
// TODO: Should / can it be changed to return length of the column type?
func (rows *Rows) ColumnTypeLength(i int) (int64, bool) {
	if len(rows.defines) < i+1 {
		return 0, false
	}

	if rows.defines[i].dataType == oci.SQLT_AFC {
		return int64(rows.defines[i].maxSize / 2), true
	}
	return int64(rows.defines[i].maxSize), true
}

// ColumnTypeScanType implement RowsColumnTypeScanType.
func (rows *Rows) ColumnTypeScanType(i int) reflect.Type {
	if len(rows.defines) < i+1 {
		return typeNil
	}

	switch rows.defines[i].dataType {
	case oci.SQLT_AFC, oci.SQLT_CHR, oci.SQLT_VCS, oci.SQLT_AVC, oci.SQLT_CLOB, oci.SQLT_RDD:
		return typeString
	case oci.SQLT_BIN, oci.SQLT_BLOB:
		return typeSliceByte
	case oci.SQLT_INT:
		return typeInt64
	case oci.SQLT_BDOUBLE, oci.SQLT_IBDOUBLE, oci.SQLT_BFLOAT, oci.SQLT_IBFLOAT, oci.SQLT_NUM:
		return typeFloat64
	case oci.SQLT_TIMESTAMP, oci.SQLT_DAT, oci.SQLT_TIMESTAMP_TZ, oci.SQLT_TIMESTAMP_LTZ:
		return typeTime
	case oci.SQLT_INTERVAL_DS, oci.SQLT_INTERVAL_YM:
		return typeInt64
	}

	return typeNil
}
