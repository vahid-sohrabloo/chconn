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
}

func (e ErrInvalidType) Error() string {
	return fmt.Sprintf("the chconn type '%s' is mapped to ClickHouse type '%s', which does not match the expected ClickHouse type '%s'",
		e.chconnType,
		e.goToChType,
		e.chType)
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
