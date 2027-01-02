package column

import (
	"bytes"
	"fmt"
	"reflect"
	"slices"
	"strconv"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

// How well a column fits a type of a Variant.
const (
	fitsNot   = iota - 1
	fitsSize  // the values have the size, or are of the same kind of type
	fitsKind  // and are stored as the same Go kind, or the column takes the type
	fitsExact // the type is that of the column
)

// variantOrderErr returns an error when the columns of a Variant made by hand
// are not in the order of its types: NewVariant sorts them by their own types, and
// such as a uint32 for a DateTime has another place there. It is an error when a
// column cannot have the values of its type, or when two columns would fit as well
// or better the other way around. The columns know their type in the header, and
// refused has those that do not take it.
func variantOrderErr(columns []ColumnCore, refused []int) error {
	fits := make([]int, len(columns))
	exact := true
	for i, col := range columns {
		fits[i] = typeFit(col, col.Type())
		if !slices.Contains(refused, i) {
			fits[i] = max(fits[i], fitsKind)
		}
		if fits[i] == fitsNot {
			//nolint:err113
			return fmt.Errorf("Variant: a %s cannot be written as %s: use columns of the types of the Variant",
				col.chconnType(), columns[i].Type())
		}
		exact = exact && fits[i] == fitsExact
	}
	if exact {
		return nil
	}
	for i := range columns {
		for j := range i {
			if fits[i] == fitsExact && fits[j] == fitsExact || sameOwnType(columns[i], columns[j]) {
				continue
			}
			a, b := typeFit(columns[i], columns[j].Type()), typeFit(columns[j], columns[i].Type())
			now, swapped := fits[i]+fits[j], a+b
			if a == fitsNot || b == fitsNot || swapped < now ||
				swapped == now && (fits[i] == fitsExact || fits[j] == fitsExact) {
				continue
			}
			//nolint:err113
			return fmt.Errorf("Variant: cannot tell which of %s and %s is %s and which is %s: use columns of the types of the Variant",
				columns[j].chconnType(), columns[i].chconnType(), columns[j].Type(), columns[i].Type())
		}
	}
	return nil
}

// fixedSize is a column of values of one Go type, which has a fixed size.
type fixedSize interface{ goType() reflect.Type }

func (c *Base[T]) goType() reflect.Type { return c.rtype }

func (c *ArrayBase) listOf() ColumnCore { return c.dataColumn }

// sameOwnType reports whether NewVariant leaves a and b in the order they were given.
func sameOwnType(a, b ColumnCore) bool {
	listA, okA := a.(interface{ listOf() ColumnCore })
	listB, okB := b.(interface{ listOf() ColumnCore })
	if okA && okB {
		return sameOwnType(listA.listOf(), listB.listOf())
	}
	if a.chconnType() == b.chconnType() && a.structType() == b.structType() { // the names of some leave out what is in them
		return true
	}
	fixedA, okA := a.(fixedSize)
	fixedB, okB := b.(fixedSize)
	if !okA || !okB {
		return false
	}
	typeA, typeB := fixedA.goType(), fixedB.goType()
	named := reflect.TypeFor[getCHType]()
	return typeA.Kind() == typeB.Kind() && typeA.Kind() != reflect.Struct && typeA.Size() == typeB.Size() &&
		!typeA.Implements(named) && !typeB.Implements(named)
}

// typeFit returns how well the Go type of col fits a type. It does not look at the
// header that col has.
func typeFit(col ColumnCore, chType []byte) int {
	chType = helper.FilterSimpleAggregate(chType)
	name, params, _ := bytes.Cut(chType, []byte("("))
	if list, ok := col.(interface{ listOf() ColumnCore }); ok && helper.IsArray(chType) {
		return typeFit(list.listOf(), chType[helper.LenArrayStr:len(chType)-1])
	}
	fixed, ok := col.(fixedSize)
	if !ok {
		own := helper.ServerType([]byte(col.structType()))
		ownName, _, _ := bytes.Cut(own, []byte("("))
		switch {
		case bytes.Equal(own, helper.ServerType(chType)):
			return fitsExact
		case bytes.Equal(ownName, name) && !helper.IsFixedString(chType): // of another size
			return fitsSize
		}
		return fitsNot
	}
	has := fixed.goType()
	named := namesType(has, chType)
	if string(name) == "FixedString" {
		size, err := strconv.Atoi(string(bytes.Trim(params, " )")))
		switch {
		case err != nil || int(has.Size()) != size:
			return fitsNot
		case named || has.Kind() == reflect.Array && has.PkgPath() == "":
			return fitsExact
		}
		return fitsSize
	}
	wants := goTypeOf(string(name), params)
	switch {
	case wants == nil || has.Size() != wants.Size():
		return fitsNot
	case named:
		return fitsExact
	case has == wants && !bytes.HasPrefix(name, []byte("Enum")): // an Enum has no Go type of its own
		return fitsExact
	case has.Kind() == wants.Kind() && has.ConvertibleTo(wants):
		return fitsKind
	}
	return fitsSize
}

// namesType reports whether chType is the type that t says it is of.
func namesType(t reflect.Type, chType []byte) bool {
	own, ok := reflect.TypeAssert[getCHType](reflect.Zero(t))
	return ok && bytes.Equal(helper.ServerType([]byte(own.GetCHType())), helper.ServerType(chType))
}

// goTypes has the Go type for the values of each type of a fixed size, but for
// FixedString and Decimal.
var goTypes = func() map[string]reflect.Type {
	byName := map[string]reflect.Type{
		"Enum8":  reflect.TypeFor[int8](),
		"Enum16": reflect.TypeFor[int16](),
		"Time64": reflect.TypeFor[types.ChTime64](),
	}
	for _, t := range []reflect.Type{
		reflect.TypeFor[bool](),
		reflect.TypeFor[int8](),
		reflect.TypeFor[int16](),
		reflect.TypeFor[int32](),
		reflect.TypeFor[int64](),
		reflect.TypeFor[types.Int128](),
		reflect.TypeFor[types.Int256](),
		reflect.TypeFor[uint8](),
		reflect.TypeFor[uint16](),
		reflect.TypeFor[uint32](),
		reflect.TypeFor[uint64](),
		reflect.TypeFor[types.Uint128](),
		reflect.TypeFor[types.Uint256](),
		reflect.TypeFor[float32](),
		reflect.TypeFor[float64](),
		reflect.TypeFor[types.BFloat16](),
		reflect.TypeFor[types.Date](),
		reflect.TypeFor[types.Date32](),
		reflect.TypeFor[types.DateTime](),
		reflect.TypeFor[types.DateTime64](),
		reflect.TypeFor[types.ChTime](),
		reflect.TypeFor[types.UUID](),
		reflect.TypeFor[types.IPv4](),
		reflect.TypeFor[types.IPv6](),
	} {
		byName[goTypeToChType[t.String()]] = t
	}
	return byName
}()

// hasSize reports whether the values of a type have a fixed size, and this one.
func hasSize(chType []byte, size int) bool {
	if string(chType) == "Nothing" {
		return size == 1
	}
	n := valueSize(chType)
	return n > 0 && n == size
}

// maxFixedString is the largest N of a FixedString(N) in ClickHouse.
const maxFixedString = 0xFFFFFF

// valueSize returns the size of the values of a type, or 0 when that is not fixed.
func valueSize(chType []byte) int {
	name, params, _ := bytes.Cut(chType, []byte("("))
	switch string(name) {
	case "FixedString":
		n, _ := strconv.Atoi(string(bytes.Trim(params, " )")))
		if n < 0 || n > maxFixedString {
			return 0
		}
		return n
	case "Decimal32", "Decimal64", "Decimal128", "Decimal256":
		bits, _ := strconv.Atoi(string(name[len("Decimal"):]))
		return bits / 8
	}
	if bytes.HasPrefix(name, []byte("Interval")) {
		return Int64Size
	}
	t := goTypeOf(string(name), params)
	if t == nil {
		return 0
	}
	return int(t.Size())
}

// goTypeOf returns the Go type for the values of a type, or nil for one whose
// values have no fixed size.
func goTypeOf(name string, params []byte) reflect.Type {
	if name != "Decimal" {
		return goTypes[name]
	}
	digits, _, _ := bytes.Cut(params, []byte(","))
	precision, err := strconv.Atoi(string(bytes.TrimSpace(digits)))
	switch {
	case err != nil:
		return nil
	case precision <= 9:
		return reflect.TypeFor[types.Decimal32]()
	case precision <= 18:
		return reflect.TypeFor[types.Decimal64]()
	case precision <= 38:
		return reflect.TypeFor[types.Decimal128]()
	}
	return reflect.TypeFor[types.Decimal256]()
}
