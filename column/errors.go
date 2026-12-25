package column

import (
	"errors"
	"fmt"
)

// ErrInvalidType is returned when the Go column type does not match the expected ClickHouse type.
type ErrInvalidType struct {
	chType     string
	goToChType string
	chconnType string
	sameLayout bool
}

// SameLayout reports whether the data of the column is laid out as that of the type, such
// as a uint32 for a DateTime. Then it is as right as the numbers in it.
func (e ErrInvalidType) SameLayout() bool { return e.sameLayout }

func (e ErrInvalidType) Error() string {
	return fmt.Sprintf("the chconn type '%s' is mapped to ClickHouse type '%s', which does not match the expected ClickHouse type '%s'",
		e.chconnType,
		e.goToChType,
		e.chType)
}

// sameLayout is SameLayout of the error of a column inside another one.
func sameLayout(err error) bool {
	var invalidType *ErrInvalidType
	return errors.As(err, &invalidType) && invalidType.sameLayout
}

func isInvalidType(err error) bool {
	var invalidType *ErrInvalidType // a Variant adds which member it is
	return errors.As(err, &invalidType)
}

// ErrScanType is returned when a column value cannot be scanned into the given destination type.
type ErrScanType struct {
	destType   string
	columnType string
}

func (e ErrScanType) Error() string {
	return fmt.Sprintf("cannot scan type '%s' into dest type '%s'", e.columnType, e.destType)
}
