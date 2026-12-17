package oci8

import (
	"unsafe"

	"github.com/mattn/go-oci8/internal/oci"
)

// getInt64 gets int64 from pointer
func getInt64(p unsafe.Pointer) int64 {
	return int64(*(*sb8)(p))
}

// getUint64 gets uint64 from pointer
func getUint64(p unsafe.Pointer) uint64 {
	return uint64(*(*sb8)(p))
}

// getFloat64 gets float64 from pointer
func getFloat64(p unsafe.Pointer) float64 {
	return float64(*(*float64)(p))
}

// cInt64 puts an int64 into C memory.
// must be freed
func cInt64(v int64) unsafe.Pointer {
	p := oci.Malloc(8)
	*(*sb8)(p) = sb8(v)
	return p
}

// cFloat64 puts a float64 into C memory.
// must be freed
func cFloat64(v float64) unsafe.Pointer {
	p := oci.Malloc(8)
	*(*float64)(p) = float64(v)
	return p
}

// cByte converts byte slice to OraText.
// must be freed
func cByte(b []byte) *oci.OraText {
	p := oci.Malloc(uintptr(len(b)))
	pp := (*[1 << 30]byte)(p)
	copy(pp[:], b)
	return (*oci.OraText)(p)
}

// cByteN converts byte slice to C OraText with size.
// must be freed
func cByteN(b []byte, size int) *oci.OraText {
	p := oci.Malloc(uintptr(size))
	pp := (*[1 << 30]byte)(p)
	copy(pp[:], b)
	return (*oci.OraText)(p)
}

// cString coverts string to C OraText.
// must be freed
func cString(s string) *oci.OraText {
	p := oci.Malloc(uintptr(len(s) + 1))
	pp := (*[1 << 30]byte)(p)
	copy(pp[:], s)
	pp[len(s)] = 0
	return (*oci.OraText)(p)
}

// cStringN coverts string to C OraText with size.
// must be freed
func cStringN(s string, size int) *oci.OraText {
	p := oci.Malloc(uintptr(size))
	pp := (*[1 << 30]byte)(p)
	copy(pp[:], s)
	if len(s) < size {
		pp[len(s)] = 0
	} else {
		pp[size-1] = 0
	}
	return (*oci.OraText)(p)
}

// CGoStringN coverts C OraText to Go string
func cGoStringN(s *oci.OraText, size int) string {
	if size == 0 {
		return ""
	}
	p := (*[1 << 30]byte)(unsafe.Pointer(s))
	buf := make([]byte, size)
	copy(buf, p[:])
	return *(*string)(unsafe.Pointer(&buf))
}

// freeDefines frees defines
func freeDefines(defines []defineStruct) {
	for i := 0; i < len(defines); i++ {
		if len(defines[i].subDefines) > 0 {
			freeDefines(defines[i].subDefines)
		}
		defines[i].subDefines = nil
		if defines[i].pbuf != nil {
			freeBuffer(defines[i].pbuf, defines[i].dataType)
			defines[i].pbuf = nil
		}
		if defines[i].length != nil {
			oci.Free(unsafe.Pointer(defines[i].length))
			defines[i].length = nil
		}
		if defines[i].indicator != nil {
			oci.Free(unsafe.Pointer(defines[i].indicator))
			defines[i].indicator = nil
		}
		defines[i].defineHandle = nil // should be freed by oci statement close
	}
}

// freeBinds frees binds
func freeBinds(binds []bindStruct) {
	for _, bind := range binds {
		if bind.pbuf != nil {
			freeBuffer(bind.pbuf, bind.dataType)
			bind.pbuf = nil
		}
		if bind.length != nil {
			oci.Free(unsafe.Pointer(bind.length))
			bind.length = nil
		}
		if bind.indicator != nil {
			oci.Free(unsafe.Pointer(bind.indicator))
			bind.indicator = nil
		}
		bind.bindHandle = nil // freed by oci statement close
	}
}

// freeBuffer calles OCIDescriptorFree to free double pointer to buffer
// or calles C free to free pointer to buffer
func freeBuffer(buffer unsafe.Pointer, dataType ub2) {
	switch dataType {
	case oci.SQLT_CLOB, oci.SQLT_BLOB:
		oci.OCIDescriptorFree(*(*unsafe.Pointer)(buffer), oci.OCI_DTYPE_LOB)
	case oci.SQLT_TIMESTAMP:
		oci.OCIDescriptorFree(*(*unsafe.Pointer)(buffer), oci.OCI_DTYPE_TIMESTAMP)
	case oci.SQLT_TIMESTAMP_TZ:
		oci.OCIDescriptorFree(*(*unsafe.Pointer)(buffer), oci.OCI_DTYPE_TIMESTAMP_TZ)
	case oci.SQLT_TIMESTAMP_LTZ:
		oci.OCIDescriptorFree(*(*unsafe.Pointer)(buffer), oci.OCI_DTYPE_TIMESTAMP_LTZ)
	case oci.SQLT_INTERVAL_DS:
		oci.OCIDescriptorFree(*(*unsafe.Pointer)(buffer), oci.OCI_DTYPE_INTERVAL_DS)
	case oci.SQLT_INTERVAL_YM:
		oci.OCIDescriptorFree(*(*unsafe.Pointer)(buffer), oci.OCI_DTYPE_INTERVAL_YM)
	case oci.SQLT_RSET:
		oci.OCIDescriptorFree(*(*unsafe.Pointer)(buffer), oci.OCI_HTYPE_STMT)
	default:
		oci.Free(buffer)
	}
}
