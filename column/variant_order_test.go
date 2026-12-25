package column

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/types"
)

type (
	orderMoment int64
	orderPrice  int64
)

type orderTag [16]byte

func (orderTag) GetCHType() string { return "FixedString(16)" }

type orderShort uint8 // is not the size of its type

func (orderShort) GetCHType() string  { return "DateTime" }
func (orderMoment) GetCHType() string { return "DateTime64(3)" }
func (orderPrice) GetCHType() string  { return "Decimal(18, 2)" }

func TestVariantOrder(t *testing.T) {
	type epoch uint32
	type tally uint32
	for _, tc := range []struct {
		chType  string
		columns []ColumnCore
		refused bool
	}{
		{"Variant(DateTime64(3), Decimal(18, 2))", []ColumnCore{New[types.Decimal64](), New[int64]()}, true},
		{"Variant(DateTime64(3), Int64)", []ColumnCore{New[int64](), New[int64]()}, false},
		{"Variant(DateTime64(3), Int64)", []ColumnCore{New[types.DateTime64](), New[int64]()}, false},
		{"Variant(DateTime64(3), UInt64)", []ColumnCore{New[int64](), New[uint64]()}, false},
		{"Variant(Decimal(18, 2), Int64)", []ColumnCore{New[types.Decimal64](), New[int64]()}, false},
		{"Variant(Enum8('a' = 1), Int8)", []ColumnCore{New[int8](), New[int8]()}, false},
		{"Variant(Enum8('a' = 1), String)", []ColumnCore{New[int8](), NewString()}, false},
		{"Variant(FixedString(16), UUID)", []ColumnCore{New[types.UUID](), New[[16]byte]()}, false},
		{"Variant(FixedString(2), String)", []ColumnCore{NewFixedString(2), NewString()}, false},
		{"Variant(IPv4, Int32)", []ColumnCore{New[uint32](), New[int32]()}, true},
		{"Variant(Array(DateTime), Array(Int32))", []ColumnCore{New[uint32]().Array(), New[int32]().Array()}, true},
		{"Variant(Array(Int32), Map(String, String))", []ColumnCore{
			NewMap[string, string](NewString(), NewString()), New[int32]().Array(),
		}, false},
		{"Variant(LowCardinality(String), Tuple(Int32, String))", []ColumnCore{NewString().LC(), NewTuple(New[int32](), NewString())}, false},
		{"Variant(Array(DateTime), Array(Int32))", []ColumnCore{
			New[uint32]().SetStrict(false).Array(), New[int32]().SetStrict(false).Array(),
		}, true},
		{"Variant(DateTime('UTC'), UInt32)", []ColumnCore{New[epoch](), New[tally]()}, false}, // both sort as UInt32
		{"Variant(FixedString(3), String)", []ColumnCore{NewFixedString(2), NewString()}, true},
		{"Variant(Array(Date32), Array(DateTime))", []ColumnCore{New[int32]().Array(), New[uint32]().Array()}, false},
		{"Variant(Array(DateTime), String)", []ColumnCore{New[uint64]().Array(), NewString()}, true},
		{"Variant(Array(Array(DateTime)), Array(Array(Int32)))", []ColumnCore{
			NewArrayBase(New[uint32]().Array()), NewArrayBase(New[int32]().Array()),
		}, true},
		{"Variant(LowCardinality(Date), LowCardinality(DateTime))", []ColumnCore{
			NewDate[types.Date]().LC(), NewDate[types.DateTime]().LC(),
		}, false},
		{"Variant(FixedString(16), UUID)", []ColumnCore{New[orderTag](), New[[16]byte]()}, false},
		{"Variant(DateTime, String)", []ColumnCore{New[orderShort](), NewString()}, true},
		{"Variant(DateTime64(3), Decimal(18, 2))", []ColumnCore{New[orderPrice](), New[orderMoment]()}, false},
	} {
		v := NewVariant(tc.columns...)
		_ = v.SetColumnHeader(ColumnHeader{ChType: []byte(tc.chType)})
		if tc.refused {
			require.Error(t, v.ValidateInsert(), tc.chType)
		} else {
			require.NoError(t, v.ValidateInsert(), tc.chType)
		}
	}
}
