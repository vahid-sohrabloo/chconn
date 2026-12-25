package column

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/vahid-sohrabloo/chconn/v3/internal/helper"
	"github.com/vahid-sohrabloo/chconn/v3/internal/readerwriter"
	"github.com/vahid-sohrabloo/chconn/v3/types"
)

func setType(t *testing.T, col ColumnCore, chType string) {
	t.Helper()
	require.NoError(t, col.SetColumnHeader(ColumnHeader{ChType: []byte(chType)}), chType)
}

// A Date column used for another query has the time zone of its type.
func TestDateLocationOfTheLastType(t *testing.T) {
	col := NewDate[types.DateTime]()
	for _, zone := range []string{"UTC", "America/New_York", "America/New_York", "Asia/Tokyo"} {
		setType(t, col, "DateTime('"+zone+"')")
		assert.Equal(t, zone, col.Location().String())
	}
	setType(t, col, "DateTime")
	assert.Equal(t, time.Local, col.Location())

	own := time.FixedZone("own", 3600)
	col.SetLocation(own)
	for _, chType := range []string{"DateTime('UTC')", "DateTime", "DateTime('Asia/Tokyo')"} {
		setType(t, col, chType)
		assert.Same(t, own, col.Location())
	}

	col64 := NewDate[types.DateTime64]()
	setType(t, col64, "DateTime64(3, 'UTC')")
	setType(t, col64, "Decimal(18, 2)")
}

// So has one made by the type, with its precision.
func TestDateOfAnotherType(t *testing.T) {
	col, err := ColumnByType([]byte("DateTime('UTC')"), 0, false, false, "Asia/Tokyo")
	require.NoError(t, err)
	for _, tc := range [][2]string{
		{"DateTime('America/New_York')", "America/New_York"},
		{"DateTime", "Asia/Tokyo"},
		{"DateTime('UTC')", "UTC"},
	} {
		setType(t, col, tc[0])
		assert.Equal(t, tc[1], col.(*Date[types.DateTime]).Location().String(), tc[0])
	}

	col, err = ColumnByType([]byte("DateTime64(3, 'UTC')"), 0, false, false, "Asia/Tokyo")
	require.NoError(t, err)
	setType(t, col, "DateTime64(6, 'UTC')")
	date := col.(*Date[types.DateTime64])
	date.values, date.numRow = []types.DateTime64{1_234_567}, 1
	assert.Equal(t, time.UnixMicro(1_234_567).UTC(), date.Row(0))
}

// SetLocation(nil) gives back the time zone of the type.
func TestDateClearLocation(t *testing.T) {
	col := NewDate[types.DateTime]()
	setType(t, col, "DateTime('UTC')")
	col.SetLocation(time.FixedZone("own", 3600))
	setType(t, col, "DateTime('Asia/Tokyo')")
	assert.Equal(t, "own", col.Location().String())
	col.SetLocation(nil)
	assert.Equal(t, "Asia/Tokyo", col.Location().String())
	setType(t, col, "DateTime")
	assert.Equal(t, time.Local, col.Location())
}

func TestDynamicPoolKeepsTimeZone(t *testing.T) {
	pool := newDynamicColumnPool()
	for _, zone := range []string{"Asia/Tokyo", "America/New_York", ""} {
		for range 2 {
			col, err := pool.getColumn("DateTime", zone)
			require.NoError(t, err)
			want := zone
			if zone == "" {
				want = "UTC"
			}
			assert.Equal(t, want, col.(*Date[types.DateTime]).Location().String())
			pool.putColumn("DateTime", zone, col)
		}
	}
}

func TestNumberAfterDecimalType(t *testing.T) {
	col := New[int32]()
	col.Append(123)
	setType(t, col, "Decimal(9, 2)")
	assert.Equal(t, `"1.23"`, string(col.ToJSON(0, false, nil)))
	setType(t, col, "Int32")
	assert.Equal(t, "123", string(col.ToJSON(0, false, nil)))
	var got any
	require.NoError(t, col.Scan(0, &got))
	assert.Equal(t, int32(123), got)
}

// A time in the shared data of a Dynamic reads as one of a member.
func TestDynamicSharedDateTime64Zone(t *testing.T) {
	tokyo, err := time.LoadLocation("Asia/Tokyo")
	require.NoError(t, err)
	col, err := ColumnByType([]byte("DateTime64(3)"), 0, false, false, "Asia/Tokyo")
	require.NoError(t, err)
	assert.Equal(t, tokyo, col.(*Date[types.DateTime64]).Location())
	r := &sharedReader{data: []byte{byte(helper.BinaryTypeIndexDateTime64UTC), 3}, zone: tokyo}
	shared, err := r.readType(0)
	require.NoError(t, err)
	assert.Equal(t, tokyo, shared.loc)
}

// The same header again keeps members with names in place.
func TestVariantNamedMembersKeepTheirRows(t *testing.T) {
	const chType = "Variant(a Tuple(select UInt8), b Tuple(a UInt8))"
	col, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
	require.NoError(t, err)
	v := col.(*Variant)
	for i, value := range []uint8{11, 22} {
		require.NoError(t, v.columns[i].AppendAny([]any{value}))
		v.AppendDiscriminators(uint8(i))
	}
	for range 2 {
		setType(t, v, chType)
		assert.Equal(t, []uint8{0, 1}, v.discriminators.Data())
		assert.JSONEq(t, `{"select":11}`, string(v.ToJSON(0, false, nil)))
		assert.JSONEq(t, `{"a":22}`, string(v.ToJSON(1, false, nil)))
	}
}

// Members made without names take a header that has names.
func TestVariantHeaderWithNames(t *testing.T) {
	member := func(name string) *Tuple {
		col := NewTuple(New[uint8]())
		setType(t, col, "Tuple("+name+" UInt8)")
		return col
	}
	selected, a := member("select"), member("a")
	v := NewVariant(selected, a)
	require.NoError(t, selected.AppendAny([]any{uint8(11)}))
	v.AppendDiscriminators(selected.getLocationInParent())
	require.NoError(t, a.AppendAny([]any{uint8(22)}))
	v.AppendDiscriminators(a.getLocationInParent())
	setType(t, v, "Variant(a Tuple(select UInt8), `b,c` Tuple(a UInt8))")
	assert.JSONEq(t, `{"select":11}`, string(v.ToJSON(0, false, nil)))
	assert.JSONEq(t, `{"a":22}`, string(v.ToJSON(1, false, nil)))
	assert.Equal(t, "`b,c` Tuple(a UInt8)", string(memberType(helper.ColumnData{Name: []byte("b,c"), ChType: []byte("Tuple(a UInt8)")})))
}

// A member without a name does not take the place of one that has the name.
func TestVariantHeaderWithSomeNames(t *testing.T) {
	member := func() *Tuple {
		col := NewTuple(New[uint8]())
		setType(t, col, "Tuple(select UInt8)")
		return col
	}
	unnamed, named := member(), member()
	named.SetName([]byte("z"))
	v := NewVariant(unnamed, named)
	setType(t, v, "Variant(A Tuple(`select` UInt8), Tuple(`select` UInt8))")
	assert.Same(t, named, v.Columns()[0])
	assert.Same(t, unnamed, v.Columns()[1])
}

func TestDynamicReadHeaderWithoutServerInfo(t *testing.T) {
	w := readerwriter.NewWriter()
	w.Uint64(2)
	w.Uvarint(0)
	w.Uint64(0)
	w.Uint8(0)
	w.Uvarint(2)
	w.Uint8(uint8(helper.BinaryTypeIndexUInt8))
	w.Uint8(19)
	col := NewDynamic()
	setType(t, col, "Dynamic")
	require.NoError(t, col.ReadHeader(readerwriter.NewReader(w.Output()), nil))
	require.NoError(t, col.ReadRaw(1))
	assert.Equal(t, uint8(19), col.Row(0))
}

func TestDynamicOfTwoSharedVariants(t *testing.T) {
	require.ErrorContains(t, NewDynamic(New[uint8](), NewSharedVariant(), NewSharedVariant()).ValidateInsert(), "one SharedVariant")
	require.NoError(t, NewDynamic(New[uint8](), NewSharedVariant()).ValidateInsert())
}

// The server writes a space after the comma, a type made by hand may not.
func TestDateTime64TypeWithoutSpace(t *testing.T) {
	for _, chType := range []string{"DateTime64(3,'Asia/Tokyo')", "DateTime64( 3 , 'Asia/Tokyo' )"} {
		byType, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
		require.NoError(t, err, chType)
		header := NewDate[types.DateTime64]()
		setType(t, header, chType)
		inside := NewDate[types.DateTime64]()
		setType(t, inside.Array(), "Array("+chType+")")
		for _, c := range []*Date[types.DateTime64]{byType.(*Date[types.DateTime64]), header, inside} {
			assert.Equal(t, "Asia/Tokyo", c.Location().String(), chType)
			assert.Equal(t, 3, c.precision, chType)
		}
	}
}

func TestDecimalTypeWithoutSpace(t *testing.T) {
	for _, chType := range []string{"Decimal(18,2)", "Decimal( 18 , 2 )"} {
		byType, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
		require.NoError(t, err, chType)
		for _, col := range []ColumnCore{byType, New[types.Decimal64]()} {
			setType(t, col, chType)
			require.NoError(t, col.AppendAny(types.Decimal64(125)))
			assert.Equal(t, `"1.25"`, string(col.ToJSON(0, false, nil)), chType)
		}
	}
}

func TestFixedStringTypeWithSpaces(t *testing.T) {
	const chType = "FixedString( 3 )"
	byType, err := ColumnByType([]byte(chType), 0, false, false, "")
	require.NoError(t, err)
	for _, col := range []ColumnCore{byType, NewFixedString(3), New[[3]byte]()} {
		setType(t, col, chType)
	}
}

// Digits that no server has would index past the powers of ten later.
func TestDigitsOutOfRange(t *testing.T) {
	for _, chType := range []string{"DateTime64(10, 'UTC')", "DateTime64(-1)"} {
		_, err := ColumnByType([]byte(chType), 0, false, false, "UTC")
		require.ErrorContains(t, err, "between 0 and 9", chType)
		require.ErrorContains(t, NewDate[types.DateTime64]().SetColumnHeader(ColumnHeader{ChType: []byte(chType)}), "between 0 and 9", chType)
	}
	for _, chType := range []string{"Decimal(9, -1)", "Decimal(9, 10)"} {
		require.ErrorContains(t, New[types.Decimal32]().SetColumnHeader(ColumnHeader{ChType: []byte(chType)}), "invalid scale", chType)
	}
}
