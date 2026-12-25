package blockio

import "github.com/vahid-sohrabloo/chconn/v3/column"

// AppendRow appends a value to each column. When one refuses its value it returns its index
// and the error, and no column has the row. The columns can be of different lengths.
func AppendRow(columns []column.ColumnCore, values []any) (int, error) {
	for i, value := range values {
		if err := columns[i].AppendAny(value); err != nil {
			for _, col := range columns[:i] {
				col.Remove(col.NumRow() - 1)
			}
			return i, err
		}
	}
	return 0, nil
}
