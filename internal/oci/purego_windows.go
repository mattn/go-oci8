package oci

import "syscall"

var libraryNames = []string{"oci.dll"}

func openLibc() (uintptr, error) {
	h, err := syscall.LoadLibrary("msvcrt.dll")
	return uintptr(h), err
}

func openLibrary(name string) (uintptr, error) {
	h, err := syscall.LoadLibrary(name)
	return uintptr(h), err
}

func findSymbol(lib uintptr, name string) (uintptr, error) {
	return syscall.GetProcAddress(syscall.Handle(lib), name)
}
