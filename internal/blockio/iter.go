package blockio

import "iter"

type stmt interface {
	Next() bool
	RowsInBlock() int
	Err() error
	Close()
}

// Iter is the Iter of a chconn.SelectStmt.
func Iter(s stmt) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		defer s.Close()
		for s.Next() {
			if !yield(s.RowsInBlock(), nil) {
				return
			}
		}
		if s.Err() != nil {
			yield(0, s.Err())
		}
	}
}

// RowIter is the RowIter of a chconn.SelectStmt.
func RowIter(s stmt) iter.Seq2[int, error] {
	return func(yield func(int, error) bool) {
		defer s.Close()
		for s.Next() {
			for i := range s.RowsInBlock() {
				if !yield(i, nil) {
					return
				}
			}
		}
		if s.Err() != nil {
			yield(0, s.Err())
		}
	}
}
