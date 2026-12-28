package model

import (
	"fmt"
	"math"
	"strings"

	"github.com/parquet-tools/parquet-go/format"
)

// chunkIndex32 converts row group and column indexes to the int32 indexes parquet-go takes.
func chunkIndex32(rgIndex, colIndex int) (int32, int32, error) {
	if rgIndex < 0 || rgIndex > math.MaxInt32 {
		return 0, 0, fmt.Errorf("row group index %d out of int32 range: %w", rgIndex, ErrInvalidRowGroupIndex)
	}
	if colIndex < 0 || colIndex > math.MaxInt32 {
		return 0, 0, fmt.Errorf("column index %d out of int32 range: %w", colIndex, ErrInvalidColumnIndex)
	}
	return int32(rgIndex), int32(colIndex), nil
}

// countLeafColumns counts the schema elements that carry a physical type
func countLeafColumns(schema []*format.SchemaElement) int {
	count := 0
	for _, elem := range schema {
		if elem.IsSetType() {
			count++
		}
	}
	return count
}

// findSchemaElement finds the schema element for a given path
//
//nolint:gocognit // Complex path matching with stack-based tree traversal - inherent complexity
func findSchemaElement(schema []*format.SchemaElement, pathInSchema []string) *format.SchemaElement {
	if len(pathInSchema) == 0 || len(schema) == 0 {
		return nil
	}

	// The schema is a flat depth-first list, so rebuild each element's path with a stack.
	type stackEntry struct {
		path       []string
		childCount int
	}

	var stack []stackEntry
	var candidates []*format.SchemaElement

	for _, elem := range schema {
		if elem.Name == "Parquet_go_root" || elem.Name == "" {
			continue
		}

		for len(stack) > 0 {
			top := &stack[len(stack)-1]
			if top.childCount > 0 {
				top.childCount--
				break
			}
			stack = stack[:len(stack)-1]
		}

		currentPath := make([]string, 0, len(stack)+1)
		for _, entry := range stack {
			currentPath = append(currentPath, entry.path[len(entry.path)-1])
		}
		currentPath = append(currentPath, elem.Name)

		if len(currentPath) == len(pathInSchema) {
			match := true
			for i := range pathInSchema {
				// Case-insensitive to match Key_value against key_value.
				if !strings.EqualFold(pathInSchema[i], currentPath[i]) {
					match = false
					break
				}
			}
			if match {
				candidates = append(candidates, elem)
			}
		}

		childCount := 0
		if elem.NumChildren != nil {
			childCount = int(*elem.NumChildren)
		}
		if childCount > 0 {
			stack = append(stack, stackEntry{
				path:       currentPath,
				childCount: childCount,
			})
		}
	}

	if len(candidates) > 0 {
		return candidates[0]
	}

	// Fall back to matching just the leaf name.
	leafName := pathInSchema[len(pathInSchema)-1]
	for _, elem := range schema {
		if strings.EqualFold(elem.Name, leafName) {
			return elem
		}
	}

	return nil
}

// formatLogicalType formats the logical type for display
func formatLogicalType(logicalType *format.LogicalType) string {
	if logicalType == nil {
		return "-"
	}

	// LogicalType is a union; report whichever member is set.
	if logicalType.IsSetSTRING() {
		return "STRING"
	}
	if logicalType.IsSetMAP() {
		return "MAP"
	}
	if logicalType.IsSetLIST() {
		return "LIST"
	}
	if logicalType.IsSetENUM() {
		return "ENUM"
	}
	if logicalType.IsSetDECIMAL() {
		decimal := logicalType.DECIMAL
		return fmt.Sprintf("DECIMAL(%d,%d)", decimal.Precision, decimal.Scale)
	}
	if logicalType.IsSetDATE() {
		return "DATE"
	}
	if logicalType.IsSetTIME() {
		time := logicalType.TIME
		unit := formatTimeUnit(time.Unit)
		adjusted := "UTC"
		if !time.IsAdjustedToUTC {
			adjusted = "local"
		}
		return fmt.Sprintf("TIME(%s,%s)", unit, adjusted)
	}
	if logicalType.IsSetTIMESTAMP() {
		ts := logicalType.TIMESTAMP
		unit := formatTimeUnit(ts.Unit)
		adjusted := "UTC"
		if !ts.IsAdjustedToUTC {
			adjusted = "local"
		}
		return fmt.Sprintf("TIMESTAMP(%s,%s)", unit, adjusted)
	}
	if logicalType.IsSetINTEGER() {
		integer := logicalType.INTEGER
		sign := "signed"
		if !integer.IsSigned {
			sign = "unsigned"
		}
		return fmt.Sprintf("INTEGER(%d,%s)", integer.BitWidth, sign)
	}
	if logicalType.IsSetUNKNOWN() {
		return "UNKNOWN"
	}
	if logicalType.IsSetJSON() {
		return "JSON"
	}
	if logicalType.IsSetBSON() {
		return "BSON"
	}
	if logicalType.IsSetUUID() {
		return "UUID"
	}
	if logicalType.IsSetFLOAT16() {
		return "FLOAT16"
	}
	if logicalType.IsSetVARIANT() {
		return "VARIANT"
	}
	if logicalType.IsSetGEOMETRY() {
		return "GEOMETRY"
	}
	if logicalType.IsSetGEOGRAPHY() {
		return "GEOGRAPHY"
	}

	return "-"
}

// formatTimeUnit formats a TimeUnit to a clean string representation
func formatTimeUnit(unit *format.TimeUnit) string {
	if unit == nil {
		return "unknown"
	}
	if unit.IsSetMILLIS() {
		return "MILLIS"
	}
	if unit.IsSetMICROS() {
		return "MICROS"
	}
	if unit.IsSetNANOS() {
		return "NANOS"
	}
	return "unknown"
}
