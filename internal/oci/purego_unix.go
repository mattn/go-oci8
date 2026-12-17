//go:build !windows

package oci

import (
	"runtime"

	"github.com/ebitengine/purego"
)

var libraryNames = func() []string {
	base, ext := "libclntsh", ".so"
	if runtime.GOOS == "darwin" {
		ext = ".dylib"
	}
	names := []string{base + ext}
	for _, v := range []string{"23.1", "21.1", "19.1", "18.1", "12.1", "11.1"} {
		if runtime.GOOS == "darwin" {
			names = append(names, base+"."+v+ext)
		} else {
			names = append(names, base+ext+"."+v)
		}
	}
	return names
}()

func openLibc() (uintptr, error) {
	switch runtime.GOOS {
	case "darwin":
		return purego.Dlopen("/usr/lib/libSystem.B.dylib", purego.RTLD_NOW|purego.RTLD_GLOBAL)
	default:
		return purego.Dlopen("libc.so.6", purego.RTLD_NOW|purego.RTLD_GLOBAL)
	}
}

func openLibrary(name string) (uintptr, error) {
	return purego.Dlopen(name, purego.RTLD_NOW|purego.RTLD_GLOBAL)
}

func findSymbol(lib uintptr, name string) (uintptr, error) {
	return purego.Dlsym(lib, name)
}
