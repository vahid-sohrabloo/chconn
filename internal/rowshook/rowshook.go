// Package rowshook lets the clients of this module that are not in the package
// chconn make its Rows, without an exported function for it.
package rowshook

// New is set by the package chconn. It returns the chconn.Rows of stmt, a
// chconn.SelectStmt that also has a method Fail(error), which ends it with an error.
// They are a chconn.Row as well, of the first row, with NewRow.
var New, NewRow func(stmt any) any
