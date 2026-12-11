package releaseupgrade

import (
	"errors"
	"os"
	"unsafe"

	"golang.org/x/sys/windows"
)

func writeProfileBackupFile(source, dest string, data []byte) error {
	// Apply the source owner and DACL at creation so the file never inherits
	// broader permissions, which would also make daemon.token unreadable.
	descriptor, err := windows.GetNamedSecurityInfo(source, windows.SE_FILE_OBJECT,
		windows.OWNER_SECURITY_INFORMATION|windows.DACL_SECURITY_INFORMATION)
	if err != nil {
		return err
	}
	name, err := windows.UTF16PtrFromString(dest)
	if err != nil {
		return err
	}
	attrs := windows.SecurityAttributes{SecurityDescriptor: descriptor}
	attrs.Length = uint32(unsafe.Sizeof(attrs))
	handle, err := windows.CreateFile(name, windows.GENERIC_WRITE, 0, &attrs,
		windows.CREATE_NEW, windows.FILE_ATTRIBUTE_NORMAL, 0)
	if err != nil {
		return err
	}
	file := os.NewFile(uintptr(handle), dest)
	_, err = file.Write(data)
	return errors.Join(err, file.Close())
}
