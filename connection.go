package oci8

import (
	"bytes"
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"time"
	"unsafe"

	"github.com/mattn/go-oci8/internal/oci"
)

// Ping database connection
func (conn *Conn) Ping(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	done := conn.ociBreakOnDone(ctx)
	result := oci.OCIPing(conn.svc, conn.errHandle, oci.OCI_DEFAULT)
	closeDone(done)

	if result == oci.OCI_SUCCESS || result == oci.OCI_SUCCESS_WITH_INFO {
		return nil
	}
	errorCode, err := conn.ociGetError()
	if errorCode == 1010 {
		// Older versions of Oracle do not support ping,
		// but a response of "ORA-01010: invalid OCI operation" confirms connectivity.
		return nil
	}

	if ctx.Err() != nil {
		// the ping was interrupted by OCIBreak because the context is done
		return ctx.Err()
	}

	conn.logger.Print("Ping error: ", err)

	switch errorCode {
	case 28, 1012, 1033, 1034, 1089, 3113, 3114, 3135, 12528, 12537:
		// see getError for the list of bad connection errors
		return driver.ErrBadConn
	}

	return err
}

// Close a connection
func (conn *Conn) Close() error {
	if conn.closed {
		return nil
	}
	conn.closed = true

	var err error
	if useOCISessionBegin {
		if rv := oci.OCISessionEnd(
			conn.svc,
			conn.errHandle,
			conn.usrSession,
			oci.OCI_DEFAULT,
		); rv != oci.OCI_SUCCESS {
			err = conn.getError(rv)
		}
		if rv := oci.OCIServerDetach(
			conn.srv,
			conn.errHandle,
			oci.OCI_DEFAULT,
		); rv != oci.OCI_SUCCESS {
			err = conn.getError(rv)
		}
		oci.OCIHandleFree(unsafe.Pointer(conn.usrSession), oci.OCI_HTYPE_SESSION)
		oci.OCIHandleFree(unsafe.Pointer(conn.srv), oci.OCI_HTYPE_SERVER)
		conn.usrSession = nil
		conn.srv = nil
	} else {
		if rv := oci.OCILogoff(
			conn.svc,
			conn.errHandle,
		); rv != oci.OCI_SUCCESS {
			err = conn.getError(rv)
		}
	}

	oci.OCIHandleFree(unsafe.Pointer(conn.svc), oci.OCI_HTYPE_SVCCTX)
	oci.OCIHandleFree(unsafe.Pointer(conn.errHandle), oci.OCI_HTYPE_ERROR)
	oci.OCIHandleFree(unsafe.Pointer(conn.txHandle), oci.OCI_HTYPE_TRANS)
	oci.OCIHandleFree(unsafe.Pointer(conn.env), oci.OCI_HTYPE_ENV)
	conn.svc = nil
	conn.errHandle = nil
	conn.txHandle = nil
	conn.env = nil

	return err
}

// Prepare prepares a query
func (conn *Conn) Prepare(query string) (driver.Stmt, error) {
	return conn.PrepareContext(context.Background(), query)
}

// PrepareContext prepares a query with context
func (conn *Conn) PrepareContext(ctx context.Context, query string) (driver.Stmt, error) {
	if conn.enableQMPlaceholders {
		query = placeholders(query)
	}

	queryP := cString(query)
	defer oci.Free(unsafe.Pointer(queryP))
	var stmtTemp *oci.OCIStmt
	stmt := &stmtTemp

	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	defer closeDone(conn.ociBreakOnDone(ctx))

	if conn.stmtCacheSize == 0 {
		if rv := oci.OCIStmtPrepare2(
			conn.svc,                // service context handle
			stmt,                    // pointer to the statement handle returned
			conn.errHandle,          // error handle
			queryP,                  // statement text
			ub4(len(query)),         // statement text length
			nil,                     // key to be used for searching the statement in the statement cache
			ub4(0),                  // length of the key
			ub4(oci.OCI_NTV_SYNTAX), // syntax - OCI_NTV_SYNTAX: syntax depends upon the version of the server
			ub4(oci.OCI_DEFAULT),    // mode
		); rv != oci.OCI_SUCCESS {
			return nil, conn.getError(rv)
		}

		return &Stmt{conn: conn, stmt: *stmt, ctx: ctx, releaseMode: oci.OCI_DEFAULT}, nil
	}

	if rv := oci.OCIStmtPrepare2(
		conn.svc,                // service context handle
		stmt,                    // pointer to the statement handle returned
		conn.errHandle,          // error handle
		queryP,                  // statement text
		ub4(len(query)),         // statement text length
		queryP,                  // key to be used for searching the statement in the statement cache
		ub4(len(query)),         // length of the key
		ub4(oci.OCI_NTV_SYNTAX), // syntax - OCI_NTV_SYNTAX: syntax depends upon the version of the server
		ub4(oci.OCI_DEFAULT),    // mode
	); rv != oci.OCI_SUCCESS && rv != oci.OCI_SUCCESS_WITH_INFO {
		// Note that oci.OCI_SUCCESS_WITH_INFO is returned the first time a statement it put into the cache
		return nil, conn.getError(rv)
	}

	return &Stmt{conn: conn, stmt: *stmt, ctx: ctx, releaseMode: oci.OCI_DEFAULT, cacheKey: query}, nil
}

// Begin starts a transaction
func (conn *Conn) Begin() (driver.Tx, error) {
	return conn.BeginTx(context.Background(), driver.TxOptions{})
}

// BeginTx starts a transaction
func (conn *Conn) BeginTx(ctx context.Context, txOptions driver.TxOptions) (driver.Tx, error) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	if conn.transactionMode != oci.OCI_TRANS_READWRITE {
		if rv := oci.OCITransStart(
			conn.svc,
			conn.errHandle,
			0,
			conn.transactionMode|oci.OCI_TRANS_NEW, // mode is: oci.OCI_TRANS_SERIALIZABLE, oci.OCI_TRANS_READWRITE, or oci.OCI_TRANS_READONLY
		); rv != oci.OCI_SUCCESS {
			return nil, conn.getError(rv)
		}
	}

	conn.inTransaction = true

	return &Tx{conn: conn}, nil
}

// getError gets error from return result (sword) or OCIError
func (conn *Conn) getError(result sword) error {
	switch result {
	case oci.OCI_SUCCESS:
		return nil
	case oci.OCI_INVALID_HANDLE:
		return ErrOCIInvalidHandle
	case oci.OCI_SUCCESS_WITH_INFO:
		return ErrOCISuccessWithInfo
	case oci.OCI_RESERVED_FOR_INT_USE:
		return ErrOCIReservedForIntUse
	case oci.OCI_NO_DATA:
		return ErrOCINoData
	case oci.OCI_NEED_DATA:
		return ErrOCINeedData
	case oci.OCI_STILL_EXECUTING:
		return ErrOCIStillExecuting
	case oci.OCI_ERROR:
		errorCode, err := conn.ociGetError()
		switch errorCode {
		/*
			bad connection errors:
			ORA-00028: your session has been killed
			ORA-01012: Not logged on
			ORA-01033: ORACLE initialization or shutdown in progress
			ORA-01034: ORACLE not available
			ORA-01089: immediate shutdown in progress - no operations are permitted
			ORA-03113: end-of-file on communication channel
			ORA-03114: Not Connected to Oracle
			ORA-03135: connection lost contact
			ORA-12528: TNS:listener: all appropriate instances are blocking new connections
			ORA-12537: TNS:connection closed
		*/
		case 28, 1012, 1033, 1034, 1089, 3113, 3114, 3135, 12528, 12537:
			return driver.ErrBadConn
		}
		return err
	}
	return fmt.Errorf("received result code %d", result)
}

// ociGetError calls OCIErrorGet then returs error code and text
func (conn *Conn) ociGetError() (int, error) {
	var errorCode sb4
	errorText := make([]byte, 1024)

	result := oci.OCIErrorGet(
		unsafe.Pointer(conn.errHandle), // error handle
		1,                              // status record number, starts from 1
		nil,                            // sqlstate, not supported in release 8.x or later
		&errorCode,                     // error code
		(*oci.OraText)(&errorText[0]),  // error message text
		1024,                           // size of the buffer provided in number of bytes
		oci.OCI_HTYPE_ERROR,            // type of the handle (OCI_HTYPE_ERR or OCI_HTYPE_ENV)
	)
	if result != oci.OCI_SUCCESS {
		return 3114, errors.New("OCIErrorGet failed")
	}

	index := bytes.IndexByte(errorText, 0)

	return int(errorCode), errors.New(string(errorText[:index]))
}

// ociAttrGet calls OCIAttrGet with OCIParam then returns attribute size and error.
// The attribute value is stored into passed value.
func (conn *Conn) ociAttrGet(paramHandle *oci.OCIParam, value unsafe.Pointer, attributeType ub4) (ub4, error) {
	var size ub4

	result := oci.OCIAttrGet(
		unsafe.Pointer(paramHandle), // Pointer to a handle type
		oci.OCI_DTYPE_PARAM,         // The handle type: OCI_DTYPE_PARAM, for a parameter descriptor
		value,                       // Pointer to the storage for an attribute value
		&size,                       // The size of the attribute value
		attributeType,               // The attribute type: https://docs.oracle.com/cd/B19306_01/appdev.102/b14250/ociaahan.htm
		conn.errHandle,              // An error handle
	)

	return size, conn.getError(result)
}

// ociAttrSet calls OCIAttrSet.
// Only uses errHandle from conn, so can be called in conn setup after errHandle has been set.
func (conn *Conn) ociAttrSet(
	handle unsafe.Pointer,
	handleType ub4,
	value unsafe.Pointer,
	valueSize ub4,
	attributeType ub4,
) error {
	result := oci.OCIAttrSet(
		handle,         // Pointer to a handle whose attribute gets modified
		handleType,     // The handle type
		value,          // Pointer to an attribute value
		valueSize,      // The size of an attribute value
		attributeType,  // The type of attribute being set
		conn.errHandle, // An error handle
	)

	return conn.getError(result)
}

// ociHandleAlloc calls OCIHandleAlloc then returns
// handle pointer to pointer, buffer pointer to pointer, and error
func (conn *Conn) ociHandleAlloc(handleType ub4, size uintptr) (*unsafe.Pointer, *unsafe.Pointer, error) {
	var handleTemp unsafe.Pointer
	handle := &handleTemp
	var bufferTemp unsafe.Pointer
	var buffer *unsafe.Pointer
	if size > 0 {
		buffer = &bufferTemp
	}

	result := oci.OCIHandleAlloc(
		unsafe.Pointer(conn.env), // An environment handle
		handle,                   // Returns a handle
		handleType,               // type of handle: https://docs.oracle.com/cd/B28359_01/appdev.111/b28395/oci02bas.htm#LNOCI87581
		size,                     // amount of user memory to be allocated
		buffer,                   // Returns a pointer to the user memory
	)

	err := conn.getError(result)
	if err != nil {
		return nil, nil, err
	}

	if size > 0 {
		return handle, buffer, nil
	}

	return handle, nil, nil
}

// ociDescriptorAlloc calls OCIDescriptorAlloc then returns
// descriptor pointer to pointer, buffer pointer to pointer, and error
func (conn *Conn) ociDescriptorAlloc(descriptorType ub4, size uintptr) (*unsafe.Pointer, *unsafe.Pointer, error) {
	var descriptorTemp unsafe.Pointer
	descriptor := &descriptorTemp
	var bufferTemp unsafe.Pointer
	var buffer *unsafe.Pointer
	if size > 0 {
		buffer = &bufferTemp
	}

	result := oci.OCIDescriptorAlloc(
		unsafe.Pointer(conn.env), // An environment handle
		descriptor,               // Returns a descriptor or LOB locator of desired type
		descriptorType,           // Specifies the type of descriptor or LOB locator to be allocated
		size,                     // Specifies an amount of user memory to be allocated for use by the application for the lifetime of the descriptor
		buffer,                   // Returns a pointer to the user memory of size xtramem_sz allocated by the call for the user for the lifetime of the descriptor
	)

	err := conn.getError(result)
	if err != nil {
		return nil, nil, err
	}

	if size > 0 {
		return descriptor, buffer, nil
	}

	return descriptor, nil, nil
}

// ociLobCreateTemporary calls OCILobCreateTemporary then returns error
func (conn *Conn) ociLobCreateTemporary(lobLocator *oci.OCILobLocator, form ub1, lobType ub1) error {

	result := oci.OCILobCreateTemporary(
		conn.svc,                 // service context handle
		conn.errHandle,           // error handle
		lobLocator,               // locator that points to the temporary LOB
		oci.OCI_DEFAULT,          // LOB character set ID. For Oracle8i or later, pass as OCI_DEFAULT.
		form,                     // character set form
		lobType,                  // type of LOB to create: OCI_TEMP_BLOB or OCI_TEMP_CLOB
		oci.TRUE,                 // Pass TRUE if the temporary LOB should be read into the cache; pass FALSE if it should not. FALSE for NOCACHE functionality
		oci.OCI_DURATION_SESSION, //  duration of the temporary LOB: OCI_DURATION_SESSION or OCI_DURATION_CALL
	)

	return conn.getError(result)
}

// ociLobRead calls OCILobRead then returns lob bytes and error.
func (conn *Conn) ociLobRead(lobLocator *oci.OCILobLocator, form ub1) ([]byte, error) {
	// set character set form
	result := oci.OCILobCharSetForm(
		conn.env,       // environment handle
		conn.errHandle, // error handle
		lobLocator,     // LOB locator
		&form,          // character set form
	)
	if result != oci.OCI_SUCCESS {
		return nil, conn.getError(result)
	}

	// get the LOB length: number of characters for CLOB/NCLOB, number of bytes for BLOB
	var lobLength oraub8
	result = oci.OCILobGetLength2(
		conn.svc,       // service context handle
		conn.errHandle, // error handle
		lobLocator,     // LOB or BFILE locator
		&lobLength,     // length of the LOB
	)
	if result != oci.OCI_SUCCESS {
		return nil, conn.getError(result)
	}

	if lobLength == 0 {
		return []byte{}, nil
	}

	// For a BLOB read lobLength bytes, for a CLOB/NCLOB read lobLength characters.
	// The character set of the buffer data is the client's NLS_LANG or NLS_CHAR,
	// so reserve up to 4 bytes per character for the conversion.
	byteAmount := lobLength
	charAmount := (oraub8)(0)
	bufferLength := lobLength
	if form != 0 { // character LOB
		charAmount = lobLength
		bufferLength = 4 * lobLength
	}
	buffer := make([]byte, int(bufferLength))

	result = oci.OCILobRead2(
		conn.svc,                   // service context handle
		conn.errHandle,             // error handle
		lobLocator,                 // LOB or BFILE locator
		&byteAmount,                // number of bytes to read. Used for BLOB and BFILE always. For CLOB and NCLOB, it is used only when char_amtp is zero. On output it is the number of bytes read.
		&charAmount,                // number of characters to read. On output it is the number of characters read.
		1,                          // the offset for the read
		unsafe.Pointer(&buffer[0]), // pointer to a buffer into which the LOB will be read
		bufferLength,               // length of the buffer
		oci.OCI_ONE_PIECE,          // read the LOB in a single piece
		nil,                        // context pointer for the callback function
		nil,                        // callback function
		0,                          // character set ID of the buffer data. If this value is 0 then csid is set to the client's NLS_LANG or NLS_CHAR value, depending on the value of csfrm.
		form,                       // character set form of the buffer data
	)
	err := conn.getError(result)
	if err != nil {
		return nil, err
	}

	return buffer[:int(byteAmount)], nil
}

// ociLobWrite calls OCILobWrite then returns error.
func (conn *Conn) ociLobWrite(lobLocator *oci.OCILobLocator, form ub1, data []byte) error {
	if len(data) == 0 {
		return nil
	}

	writeBytes := (oraub8)(len(data))

	result := oci.OCILobWrite2(
		conn.svc,                 // service context handle
		conn.errHandle,           // error handle
		lobLocator,               // LOB or BFILE locator
		&writeBytes,              // IN - The number of bytes to write to the database. OUT - The number of bytes written to the database.
		nil,                      // maximum number of characters to write
		(oraub8)(1),              // the offset for the write
		unsafe.Pointer(&data[0]), // pointer to a buffer from which the data is written
		(oraub8)(len(data)),      // length, in bytes, of the data in the buffer
		oci.OCI_ONE_PIECE,        // write the LOB in a single piece
		nil,                      // callback function
		nil,                      // callback that can be registered
		0,                        // character set ID
		form,                     // character set form
	)

	return conn.getError(result)
}

// ociDateTimeToTime coverts OCIDateTime to Go Time
func (conn *Conn) ociDateTimeToTime(dateTime *oci.OCIDateTime, ociDateTimeHasTimeZone bool) (*time.Time, error) {
	// get date
	var year sb2
	var month ub1
	var day ub1
	result := oci.OCIDateTimeGetDate(
		unsafe.Pointer(conn.env), // environment handle
		conn.errHandle,           // error handle
		dateTime,                 // pointer to an OCIDateTime
		&year,                    // year
		&month,                   // month
		&day,                     // day
	)
	err := conn.getError(result)
	if err != nil {
		return nil, err
	}

	// get time
	var hour ub1
	var min ub1
	var sec ub1
	var fsec ub4
	result = oci.OCIDateTimeGetTime(
		unsafe.Pointer(conn.env), // environment handle
		conn.errHandle,           // error handle
		dateTime,                 // pointer to an OCIDateTime
		&hour,                    // hour
		&min,                     // min
		&sec,                     // sec
		&fsec,                    // fsec
	)
	err = conn.getError(result)
	if err != nil {
		return nil, err
	}

	if !ociDateTimeHasTimeZone {
		aTime := time.Date(int(year), time.Month(month), int(day), int(hour), int(min), int(sec), int(fsec), conn.timeLocation)
		return &aTime, nil
	}

	// get OCI time zone offset
	var timeZoneHour sb1
	var timeZoneMin sb1
	result = oci.OCIDateTimeGetTimeZoneOffset(
		unsafe.Pointer(conn.env), // environment handle
		conn.errHandle,           // error handle
		dateTime,                 // pointer to an OCIDateTime
		&timeZoneHour,            // time zone hour
		&timeZoneMin,             // time zone minute
	)
	err = conn.getError(result)
	if err != nil {
		return nil, err
	}

	// return Go Time using OCI time zone offset
	aTime := time.Date(int(year), time.Month(month), int(day), int(hour), int(min), int(sec), int(fsec),
		timezoneToLocation(int64(timeZoneHour), int64(timeZoneMin)))
	return &aTime, nil
}

// timeToOCIDateTime coverts Go Time to OCIDateTime
func (conn *Conn) timeToOCIDateTime(aTime *time.Time) (*unsafe.Pointer, error) {
	var err error
	var dateTimePP *unsafe.Pointer
	dateTimePP, _, err = conn.ociDescriptorAlloc(oci.OCI_DTYPE_TIMESTAMP_TZ, 0)
	if err != nil {
		return nil, err
	}
	dateTimeP := (*oci.OCIDateTime)(*dateTimePP)

	// make time zone string formated: [+|-][HH:MM]
	_, offset := aTime.Zone()
	timeZone := make([]byte, 0, 6)
	if offset < 0 {
		timeZone = append(timeZone, '-')
		offset = -offset
	} else {
		timeZone = append(timeZone, '+')
	}
	// hours
	timeZone = appendSmallInt(timeZone, offset/3600)
	offset %= 3600
	timeZone = append(timeZone, ':')
	// minutes
	timeZone = appendSmallInt(timeZone, offset/60)

	result := oci.OCIDateTimeConstruct(
		unsafe.Pointer(conn.env),     // environment handle
		conn.errHandle,               // error handle
		dateTimeP,                    // an OCIDateTime pointer
		sb2(aTime.Year()),            // year
		ub1(aTime.Month()),           // month
		ub1(aTime.Day()),             // day
		ub1(aTime.Hour()),            // hour
		ub1(aTime.Minute()),          // minute
		ub1(aTime.Second()),          // second
		ub4(aTime.Nanosecond()),      // fractional second
		(*oci.OraText)(&timeZone[0]), // time zone string formated: [+|-][HH:MM]
		uintptr(6),                   //  time zone string length
	)
	err = conn.getError(result)
	if err != nil {
		return nil, err
	}

	return dateTimePP, nil
}

// appendSmallInt takes small int and returns an appended byte slice
// if int is > 99 or < 0 the result may not be as expected
func appendSmallInt(slice []byte, num int) []byte {
	if num == 0 {
		return append(slice, '0', '0')
	}
	if num < 10 {
		return append(slice, '0', byte('0'+num))
	}
	return append(slice, byte('0'+num/10), byte('0'+(num%10)))
}

// ociBreakOnDone arranges for OCIBreak to interrupt the current OCI call
// when ctx is canceled. The returned channel must be passed to closeDone
// once the OCI call has finished. When ctx can never be canceled, no
// goroutine is started and nil is returned.
func (conn *Conn) ociBreakOnDone(ctx context.Context) chan struct{} {
	if ctx == nil || ctx.Done() == nil {
		return nil
	}

	done := make(chan struct{})
	go conn.ociBreakDone(ctx, done)
	return done
}

// closeDone closes a channel returned by ociBreakOnDone
func closeDone(done chan struct{}) {
	if done != nil {
		close(done)
	}
}

// ociBreakDone calls OCIBreak if ctx.Done is finished before done chan is closed
func (conn *Conn) ociBreakDone(ctx context.Context, done chan struct{}) {
	select {
	case <-done:
	case <-ctx.Done():
		// select again to avoid race condition if both are done
		select {
		case <-done:
		default:
			conn.ociBreak()
		}
	}
}

// ociBreak calls OCIBreak
func (conn *Conn) ociBreak() {
	result := oci.OCIBreak(
		unsafe.Pointer(conn.svc), // service or server context handle
		conn.errHandle,           // error handle
	)
	err := conn.getError(result)
	if err != nil {
		conn.logger.Print("OCIBreak error: ", err)
	}
}
