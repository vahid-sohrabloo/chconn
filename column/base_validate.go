package column

import (
	"bytes"
	"fmt"
	"reflect"
	"strconv"
	"unsafe"

	"github.com/chconn-drivers/chconn/v4/internal/helper"
	"github.com/chconn-drivers/chconn/v4/types"
)

var chColumnByteSize = map[string]int{
	"Bool":       1,
	"Int8":       1,
	"Int16":      2,
	"Int32":      4,
	"Int64":      8,
	"Int128":     16,
	"Int256":     32,
	"UInt8":      1,
	"UInt16":     2,
	"UInt32":     4,
	"UInt64":     8,
	"UInt128":    16,
	"UInt256":    32,
	"Float32":    4,
	"Float64":    8,
	"Date":       2,
	"Date32":     4,
	"DateTime":   4,
	"DateTime64": 8,
	"UUID":       16,
	"IPv4":       4,
	"IPv6":       16,
	"BFloat16":   2,
	"Time":       4,
}

var goTypeToChType = map[string]string{
	"bool":             "Bool",
	"int8":             "Int8",
	"int16":            "Int16",
	"int32":            "Int32",
	"int64":            "Int64",
	"types.Int128":     "Int128",
	"types.Int256":     "Int256",
	"uint8":            "UInt8",
	"uint16":           "UInt16",
	"uint32":           "UInt32",
	"uint64":           "UInt64",
	"types.Uint128":    "UInt128",
	"types.Uint256":    "UInt256",
	"float32":          "Float32",
	"float64":          "Float64",
	"types.Date":       "Date",
	"types.Date32":     "Date32",
	"types.DateTime":   "DateTime",
	"types.DateTime64": "DateTime64",
	"types.UUID":       "UUID",
	"types.IPv4":       "IPv4",
	"types.IPv6":       "IPv6",
	"types.BFloat16":   "BFloat16",
	"types.ChTime":     "Time",
}

var byteChstructType = map[int]string{
	1:  "Int8|UInt8|Enum8",
	2:  "Int16|UInt16|Enum16|Date",
	4:  "Int32|UInt32|Float32|Decimal32|Date32|DateTime|IPv4",
	8:  "Int64|UInt64|Float64|Decimal64|DateTime64",
	16: "Int128|UInt128|Decimal128|IPv6|UUID",
	32: "Int256|UInt256|Decimal256",
}

// SetStrict enables or disables strict type checking when setting the column header.
// When strict, the Go type must exactly match the ClickHouse type; otherwise only the byte size must match.
func (c *Base[T]) SetStrict(strict bool) *Base[T] {
	c.strict = strict
	return c
}

// SetColumnHeader sets the column metadata and validates that the ClickHouse type is compatible with the Go type.
func (c *Base[T]) SetColumnHeader(ch ColumnHeader) error {
	err := c.setColumnHeader(ch)
	if e, ok := err.(*ErrInvalidType); ok { //nolint:errorlint // it is not wrapped
		e.sameLayout = hasSize(helper.FilterSimpleAggregate(ch.ChType), c.size)
	}
	return err
}

func (c *Base[T]) setColumnHeader(ch ColumnHeader) error {
	c.columnHeader = ch
	chType := helper.FilterSimpleAggregate(c.columnHeader.ChType)

	c.isEnum8, c.isEnum16, c.enumType = false, false, ch.ChType
	c.params, c.decimalType, c.decimalScale = nil, decimalTypeNone, 0
	if byteSize, ok := chColumnByteSize[string(chType)]; ok {
		if c.strict {
			if goTypeToChType[c.kind.String()] != string(chType) && goTypeToChType[c.rtype.String()] != string(chType) {
				return &ErrInvalidType{
					chType:     string(c.columnHeader.ChType),
					goToChType: c.structType(),
					chconnType: c.chconnType(),
				}
			}
		} else if byteSize != c.size {
			return &ErrInvalidType{
				chType:     string(c.columnHeader.ChType),
				goToChType: c.structType(),
				chconnType: c.chconnType(),
			}
		}
		return nil
	}

	if ok, err := c.checkEnum8(chType); ok {
		return err
	}
	if ok, err := c.checkEnum16(chType); ok {
		return err
	}

	if ok, err := c.checkDateTime(chType); ok {
		return err
	}

	if ok, err := c.checkDateTime64(chType); ok {
		return err
	}
	if helper.IsTime64(chType) && (!c.strict && c.size == Int64Size || c.rtype == reflect.TypeFor[types.ChTime64]()) {
		return nil
	}
	if ok, err := c.checkFixedString(chType); ok {
		return err
	}
	if ok, err := c.checkDecimal(chType); ok {
		return err
	}

	return &ErrInvalidType{
		chType:     string(c.columnHeader.ChType),
		goToChType: c.structType(),
		chconnType: c.chconnType(),
	}
}

// ValidateInsert validates the column data before inserting into ClickHouse.
func (c *Base[T]) ValidateInsert() error {
	return c.checkEnum(nil)
}

// checkEnum returns an error for a number that the Enum does not have: the server
// stores it, and then cannot read the row. nulls has 1 for a row that is NULL.
func (c *Base[T]) checkEnum(nulls []uint8) error {
	if !c.isEnum8 && !c.isEnum16 || !bytes.Equal(c.enumType, c.columnHeader.ChType) {
		return nil
	}
	if c.enumHas == nil {
		c.enumHas = make([]bool, 1<<(8*c.size))
		for number := range c.enumStringMap {
			c.enumHas[int(number)&(len(c.enumHas)-1)] = true
		}
	}
	for row := range c.values {
		number := c.enumIndex(row)
		if c.enumHas[number] || row < len(nulls) && nulls[row] == 1 {
			continue
		}
		signed := int(int16(number))
		if c.size == Int8Size {
			signed = int(int8(number))
		}
		return fmt.Errorf("value %d is the number %d, which is not in %s", row, signed, c.columnHeader.ChType)
	}
	return nil
}

// enumIndex returns the number of an Enum8 or Enum16 row without its sign.
func (c *Base[T]) enumIndex(row int) int {
	if c.size == Int8Size {
		return int(*(*uint8)(unsafe.Pointer(&c.values[row])))
	}
	return int(*(*uint16)(unsafe.Pointer(&c.values[row])))
}

func (c *Base[T]) checkEnum8(chType []byte) (bool, error) {
	if helper.IsEnum8(chType) {
		if c.strict {
			if c.kind.String() != "int8" {
				return true, &ErrInvalidType{
					chType:     string(c.columnHeader.ChType),
					goToChType: c.structType(),
					chconnType: c.chconnType(),
				}
			}
			c.isEnum8 = true
			return true, c.setEnumNames(chType[helper.Enum8StrLen : len(chType)-1])
		}
		if c.size != Int8Size {
			return true, &ErrInvalidType{
				chType:     string(c.columnHeader.ChType),
				goToChType: c.structType(),
				chconnType: c.chconnType(),
			}
		}
		c.isEnum8 = true
		return true, c.setEnumNames(chType[helper.Enum8StrLen : len(chType)-1])
	}
	return false, nil
}

// setEnumNames sets the names of the values for ToJSON, once for each type.
func (c *Base[T]) setEnumNames(values []byte) (err error) {
	if c.enumStringMap != nil && bytes.Equal(c.enumOf, values) {
		return nil
	}
	c.enumOf, c.enumHas = bytes.Clone(values), nil
	c.enumStringMap, err = helper.ExtractEnum(values)
	return err
}

func (c *Base[T]) checkEnum16(chType []byte) (bool, error) {
	if helper.IsEnum16(chType) {
		if c.strict {
			if c.kind.String() != "int16" {
				return true, &ErrInvalidType{
					chType:     string(c.columnHeader.ChType),
					goToChType: c.structType(),
					chconnType: c.chconnType(),
				}
			}
			c.isEnum16 = true
			return true, c.setEnumNames(chType[helper.Enum16StrLen : len(chType)-1])
		}
		if c.size != Int16Size {
			return true, &ErrInvalidType{
				chType:     string(c.columnHeader.ChType),
				goToChType: c.structType(),
				chconnType: c.chconnType(),
			}
		}
		c.isEnum16 = true
		return true, c.setEnumNames(chType[helper.Enum16StrLen : len(chType)-1])
	}
	return false, nil
}

func (c *Base[T]) checkDateTime(chType []byte) (bool, error) {
	if helper.IsDateTimeWithParam(chType) {
		if c.strict {
			if c.kind.String() != "uint32" {
				return true, &ErrInvalidType{
					chType:     string(c.columnHeader.ChType),
					goToChType: "UInt32|DateTime",
					chconnType: c.chconnType(),
				}
			}
		} else if c.size != DateTimeSize {
			return true, &ErrInvalidType{
				chType:     string(c.columnHeader.ChType),
				goToChType: c.structType(),
				chconnType: c.chconnType(),
			}
		}
		c.params = []any{
			// precision
			0,
			// timezone
			chType[helper.DateTimeStrLen : len(chType)-1],
		}
		return true, nil
	}
	return false, nil
}

// typeParams returns the first parameter of a type and what follows it. nameLen
// is the length of the name with its parenthesis.
func typeParams(chType []byte, nameLen int) (first, rest []byte) {
	first, rest, _ = bytes.Cut(chType[nameLen:len(chType)-1], []byte(","))
	return bytes.TrimSpace(first), bytes.TrimSpace(rest)
}

func (c *Base[T]) checkDateTime64(chType []byte) (bool, error) {
	if helper.IsDateTime64(chType) {
		if c.strict {
			if c.kind.String() != "int64" {
				return true, &ErrInvalidType{
					chType:     string(c.columnHeader.ChType),
					goToChType: "Int64|DateTime64",
					chconnType: c.chconnType(),
				}
			}
		} else if c.size != DateTime64Size {
			return true, &ErrInvalidType{
				chType:     string(c.columnHeader.ChType),
				goToChType: c.structType(),
				chconnType: c.chconnType(),
			}
		}
		digits, zone := typeParams(chType, helper.DateTime64StrLen)
		c.params = []any{digits, zone}
		return true, nil
	}
	return false, nil
}

func (c *Base[T]) checkFixedString(chType []byte) (bool, error) {
	if helper.IsFixedString(chType) {
		size, err := strconv.Atoi(string(bytes.TrimSpace(chType[helper.FixedStringStrLen : len(chType)-1])))
		if err != nil {
			return true, fmt.Errorf("invalid size: %s", err)
		}
		// TODO: check strict mode
		if c.size != size {
			return true, &ErrInvalidType{
				chType:     string(c.columnHeader.ChType),
				goToChType: c.structType(),
				chconnType: c.chconnType(),
			}
		}
		return true, nil
	}
	return false, nil
}

func (c *Base[T]) checkDecimal(chType []byte) (bool, error) {
	// TODO: handle strict mode
	if helper.IsDecimal(chType) {
		digits, scaleDigits := typeParams(chType, helper.DecimalStrLen)
		if len(scaleDigits) == 0 {
			return true, fmt.Errorf("invalid decimal type (should have precision and scale): %s", c.columnHeader.ChType)
		}

		precision, err := strconv.Atoi(string(digits))
		if err != nil {
			return true, fmt.Errorf("invalid precision: %s", err)
		}
		scale, err := strconv.Atoi(string(scaleDigits))
		if err != nil {
			return true, fmt.Errorf("invalid scale: %s", err)
		}
		if scale < 0 || scale > precision {
			return true, fmt.Errorf("invalid scale: %d. it should be between 0 and the precision %d", scale, precision)
		}
		var size int
		var decimal decimalType
		switch {
		case precision >= 1 && precision <= 9:
			decimal = decimal32Type
			size = 4
		case precision >= 10 && precision <= 18:
			decimal = decimal64Type
			size = 8
		case precision >= 19 && precision <= 38:
			decimal = decimal128Type
			size = 16
		case precision >= 39 && precision <= 76:
			decimal = decimal256Type
			size = 32
		default:
			return true, fmt.Errorf("invalid precision: %d. it should be between 1 and 76", precision)
		}
		if c.size != size {
			return true, &ErrInvalidType{
				chType:     string(c.columnHeader.ChType),
				goToChType: c.structType(),
				chconnType: c.chconnType(),
			}
		}
		c.params, c.decimalType, c.decimalScale = []any{precision, scale}, decimal, scale
		return true, nil
	}
	return false, nil
}

func (c *Base[T]) chconnType() string {
	return "column.Base[" + c.rtype.String() + "]"
}

func (c *Base[T]) structType() string {
	if c.strict {
		structType := goTypeToChType[c.kind.String()]
		if structType == "" {
			structType = goTypeToChType[c.rtype.String()]
		}
		return structType
	}
	if !helper.IsFixedString(c.columnHeader.ChType) {
		if str, ok := byteChstructType[c.size]; ok {
			return str
		}
	}
	return fmt.Sprintf("T(%d bytes size)", c.size)
}
