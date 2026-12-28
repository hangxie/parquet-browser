package model

import (
	"math"
	"testing"

	"github.com/parquet-tools/parquet-go/format"
	"github.com/stretchr/testify/require"
)

func Test_ChunkIndex32(t *testing.T) {
	// Past MaxInt32 on 64-bit; wraps negative on 32-bit, which must fail the same way.
	overflow := math.MaxInt32
	overflow++

	tests := []struct {
		name     string
		rgIndex  int
		colIndex int
		wantRG   int32
		wantCol  int32
		wantErr  error
	}{
		{"zero", 0, 0, 0, 0, nil},
		{"largest", math.MaxInt32, math.MaxInt32, math.MaxInt32, math.MaxInt32, nil},
		{"negative row group", -1, 0, 0, 0, ErrInvalidRowGroupIndex},
		{"row group past int32", overflow, 0, 0, 0, ErrInvalidRowGroupIndex},
		{"negative column", 0, -1, 0, 0, ErrInvalidColumnIndex},
		{"column past int32", 0, overflow, 0, 0, ErrInvalidColumnIndex},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			rg, col, err := chunkIndex32(tt.rgIndex, tt.colIndex)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				return
			}
			require.NoError(t, err)
			require.Equal(t, tt.wantRG, rg)
			require.Equal(t, tt.wantCol, col)
		})
	}
}

func Test_CountLeafColumns(t *testing.T) {
	tests := []struct {
		name     string
		schema   []*format.SchemaElement
		expected int
	}{
		{
			name:     "Empty schema",
			schema:   []*format.SchemaElement{},
			expected: 0,
		},
		{
			name: "Only leaf columns",
			schema: []*format.SchemaElement{
				{Name: "root", NumChildren: intPtr(2)},
				{Name: "col1", Type: parquetTypePtr(format.Type_INT32)},
				{Name: "col2", Type: parquetTypePtr(format.Type_BYTE_ARRAY)},
			},
			expected: 2,
		},
		{
			name: "Mixed leaf and group nodes",
			schema: []*format.SchemaElement{
				{Name: "root", NumChildren: intPtr(3)},
				{Name: "col1", Type: parquetTypePtr(format.Type_INT32)},
				{Name: "group", NumChildren: intPtr(2)},
				{Name: "col2", Type: parquetTypePtr(format.Type_INT64)},
				{Name: "col3", Type: parquetTypePtr(format.Type_BOOLEAN)},
			},
			expected: 3, // Only col1, col2, col3 are leaf columns
		},
		{
			name: "Only group nodes",
			schema: []*format.SchemaElement{
				{Name: "root", NumChildren: intPtr(2)},
				{Name: "group1", NumChildren: intPtr(1)},
				{Name: "group2", NumChildren: intPtr(1)},
			},
			expected: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := countLeafColumns(tt.schema)
			require.Equal(t, tt.expected, result)
		})
	}
}

func Test_FormatLogicalType(t *testing.T) {
	tests := []struct {
		name        string
		logicalType *format.LogicalType
		expected    string
	}{
		{
			name:        "Nil logical type",
			logicalType: nil,
			expected:    "-",
		},
		{
			name:        "STRING type",
			logicalType: &format.LogicalType{STRING: &format.StringType{}},
			expected:    "STRING",
		},
		{
			name:        "MAP type",
			logicalType: &format.LogicalType{MAP: &format.MapType{}},
			expected:    "MAP",
		},
		{
			name:        "LIST type",
			logicalType: &format.LogicalType{LIST: &format.ListType{}},
			expected:    "LIST",
		},
		{
			name:        "ENUM type",
			logicalType: &format.LogicalType{ENUM: &format.EnumType{}},
			expected:    "ENUM",
		},
		{
			name: "DECIMAL type",
			logicalType: &format.LogicalType{
				DECIMAL: &format.DecimalType{Precision: 10, Scale: 2},
			},
			expected: "DECIMAL(10,2)",
		},
		{
			name:        "DATE type",
			logicalType: &format.LogicalType{DATE: &format.DateType{}},
			expected:    "DATE",
		},
		{
			name:        "JSON type",
			logicalType: &format.LogicalType{JSON: &format.JsonType{}},
			expected:    "JSON",
		},
		{
			name:        "BSON type",
			logicalType: &format.LogicalType{BSON: &format.BsonType{}},
			expected:    "BSON",
		},
		{
			name:        "UUID type",
			logicalType: &format.LogicalType{UUID: &format.UUIDType{}},
			expected:    "UUID",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := formatLogicalType(tt.logicalType)
			require.Equal(t, tt.expected, result)
		})
	}
}

func Test_FindSchemaElement(t *testing.T) {
	schema := []*format.SchemaElement{
		{Name: "Parquet_go_root", NumChildren: intPtr(3)},
		{Name: "field1", Type: parquetTypePtr(format.Type_INT32)},
		{Name: "group1", NumChildren: intPtr(2)},
		{Name: "nested1", Type: parquetTypePtr(format.Type_INT64)},
		{Name: "nested2", Type: parquetTypePtr(format.Type_BOOLEAN)},
		{Name: "field2", Type: parquetTypePtr(format.Type_BYTE_ARRAY)},
	}

	tests := []struct {
		name     string
		path     []string
		expected string // expected element name or empty if nil
	}{
		{
			name:     "Empty path",
			path:     []string{},
			expected: "",
		},
		{
			name:     "Root level field",
			path:     []string{"field1"},
			expected: "field1",
		},
		{
			name:     "Nested field",
			path:     []string{"group1", "nested1"},
			expected: "nested1",
		},
		{
			name:     "Case insensitive match",
			path:     []string{"FIELD1"},
			expected: "field1",
		},
		{
			name:     "Non-existent path",
			path:     []string{"does_not_exist"},
			expected: "",
		},
		{
			name:     "Partial match only",
			path:     []string{"group1"},
			expected: "group1",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := findSchemaElement(schema, tt.path)
			if tt.expected == "" {
				require.Nil(t, result)
			} else {
				require.NotNil(t, result)
				require.Equal(t, tt.expected, result.Name)
			}
		})
	}
}

func Test_FormatLogicalType_TimeTypes(t *testing.T) {
	tests := []struct {
		name        string
		logicalType *format.LogicalType
		expected    string
	}{
		{
			name: "TIME with millis",
			logicalType: &format.LogicalType{
				TIME: &format.TimeType{
					IsAdjustedToUTC: true,
					Unit:            &format.TimeUnit{MILLIS: &format.MilliSeconds{}},
				},
			},
			expected: "TIME(MILLIS,UTC)",
		},
		{
			name: "TIME with micros",
			logicalType: &format.LogicalType{
				TIME: &format.TimeType{
					IsAdjustedToUTC: false,
					Unit:            &format.TimeUnit{MICROS: &format.MicroSeconds{}},
				},
			},
			expected: "TIME(MICROS,local)",
		},
		{
			name: "TIME with nanos",
			logicalType: &format.LogicalType{
				TIME: &format.TimeType{
					IsAdjustedToUTC: true,
					Unit:            &format.TimeUnit{NANOS: &format.NanoSeconds{}},
				},
			},
			expected: "TIME(NANOS,UTC)",
		},
		{
			name: "TIMESTAMP with millis",
			logicalType: &format.LogicalType{
				TIMESTAMP: &format.TimestampType{
					IsAdjustedToUTC: true,
					Unit:            &format.TimeUnit{MILLIS: &format.MilliSeconds{}},
				},
			},
			expected: "TIMESTAMP(MILLIS,UTC)",
		},
		{
			name: "TIMESTAMP with micros",
			logicalType: &format.LogicalType{
				TIMESTAMP: &format.TimestampType{
					IsAdjustedToUTC: false,
					Unit:            &format.TimeUnit{MICROS: &format.MicroSeconds{}},
				},
			},
			expected: "TIMESTAMP(MICROS,local)",
		},
		{
			name: "TIMESTAMP with nanos",
			logicalType: &format.LogicalType{
				TIMESTAMP: &format.TimestampType{
					IsAdjustedToUTC: true,
					Unit:            &format.TimeUnit{NANOS: &format.NanoSeconds{}},
				},
			},
			expected: "TIMESTAMP(NANOS,UTC)",
		},
		{
			name: "INTEGER with bit width",
			logicalType: &format.LogicalType{
				INTEGER: &format.IntType{
					BitWidth: 8,
					IsSigned: true,
				},
			},
			expected: "INTEGER(8,signed)",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := formatLogicalType(tt.logicalType)
			require.Equal(t, tt.expected, result)
		})
	}
}

func Test_FormatLogicalType_AdditionalTypes(t *testing.T) {
	tests := []struct {
		name        string
		logicalType *format.LogicalType
		expected    string
	}{
		{
			name:        "UNKNOWN type",
			logicalType: &format.LogicalType{UNKNOWN: &format.NullType{}},
			expected:    "UNKNOWN",
		},
		{
			name:        "JSON type",
			logicalType: &format.LogicalType{JSON: &format.JsonType{}},
			expected:    "JSON",
		},
		{
			name:        "BSON type",
			logicalType: &format.LogicalType{BSON: &format.BsonType{}},
			expected:    "BSON",
		},
		{
			name:        "UUID type",
			logicalType: &format.LogicalType{UUID: &format.UUIDType{}},
			expected:    "UUID",
		},
		{
			name:        "FLOAT16 type",
			logicalType: &format.LogicalType{FLOAT16: &format.Float16Type{}},
			expected:    "FLOAT16",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			result := formatLogicalType(tt.logicalType)
			require.Equal(t, tt.expected, result)
		})
	}
}
