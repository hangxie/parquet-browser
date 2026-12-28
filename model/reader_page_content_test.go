package model

import (
	"context"
	"testing"

	pio "github.com/hangxie/parquet-tools/io"
	"github.com/stretchr/testify/require"
)

func Test_GetPageContent_ValidIndices(t *testing.T) {
	parquetReader, err := pio.NewParquetFileReader(context.Background(), fixturePath(t, "all-types.parquet"), pio.ReadOption{})
	require.NoError(t, err)
	defer pio.CloseParquetFileReader(parquetReader)

	pr := NewParquetReader(parquetReader)

	// First, check if page 0 is a data page
	pages, err := pr.GetPageMetadataList(context.Background(), 0, 0)
	require.NoError(t, err)
	require.NotEqual(t, 0, len(pages))

	values, err := pr.GetPageContent(context.Background(), 0, 0, 1)
	require.NoError(t, err)
	require.NotEqual(t, 0, len(values))
}

func Test_GetPageContent_DictionaryPage(t *testing.T) {
	parquetReader, err := pio.NewParquetFileReader(context.Background(), fixturePath(t, "all-types.parquet"), pio.ReadOption{})
	require.NoError(t, err)
	defer pio.CloseParquetFileReader(parquetReader)

	pr := NewParquetReader(parquetReader)

	allColumns, err := pr.GetAllColumnChunksInfo(0)
	require.NoError(t, err)
	require.Equal(t, 57, len(allColumns))

	pages, err := pr.GetPageMetadataList(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, 3, len(pages))

	values, err := pr.GetPageContent(context.Background(), 0, 0, 0)
	require.NoError(t, err)
	require.Equal(t, 2, len(values))

	pages, err = pr.GetPageMetadataList(context.Background(), 0, 16)
	require.NoError(t, err)
	require.Equal(t, 4, len(pages))

	values, err = pr.GetPageContent(context.Background(), 0, 1, 0)
	require.NoError(t, err)
	require.Equal(t, 5, len(values))
}

func Test_GetPageContent_InvalidIndices(t *testing.T) {
	parquetReader, err := pio.NewParquetFileReader(context.Background(), fixturePath(t, "all-types.parquet"), pio.ReadOption{})
	require.NoError(t, err)
	defer pio.CloseParquetFileReader(parquetReader)

	pr := NewParquetReader(parquetReader)

	tests := []struct {
		name      string
		rgIndex   int
		colIndex  int
		pageIndex int
	}{
		{"Invalid row group", -1, 0, 0},
		{"Invalid column", 0, -1, 0},
		{"Invalid page", 0, 0, -1},
		{"Page out of bounds", 0, 0, 9999},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := pr.GetPageContent(context.Background(), tt.rgIndex, tt.colIndex, tt.pageIndex)
			require.Error(t, err)
		})
	}
}

func Test_GetPageContentFormatted_ValidIndices(t *testing.T) {
	parquetReader, err := pio.NewParquetFileReader(context.Background(), fixturePath(t, "all-types.parquet"), pio.ReadOption{})
	require.NoError(t, err)
	defer pio.CloseParquetFileReader(parquetReader)

	pr := NewParquetReader(parquetReader)

	pages, err := pr.GetPageMetadataList(context.Background(), 0, 0)
	require.NoError(t, err)
	require.Equal(t, 3, len(pages))

	values, err := pr.GetPageContentFormatted(context.Background(), 0, 0, 1)
	require.NoError(t, err)
	require.Equal(t, 2, len(values))
}

func Test_GetPageContentFormatted_InvalidIndices(t *testing.T) {
	parquetReader, err := pio.NewParquetFileReader(context.Background(), fixturePath(t, "all-types.parquet"), pio.ReadOption{})
	require.NoError(t, err)
	defer pio.CloseParquetFileReader(parquetReader)

	pr := NewParquetReader(parquetReader)

	tests := []struct {
		name      string
		rgIndex   int
		colIndex  int
		pageIndex int
	}{
		{"Invalid row group", -1, 0, 0},
		{"Invalid column", 0, -1, 0},
		{"Invalid page", 0, 0, -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			_, err := pr.GetPageContentFormatted(context.Background(), tt.rgIndex, tt.colIndex, tt.pageIndex)
			require.Error(t, err)
		})
	}
}

func Test_ReadDictionaryPageContent_Coverage(t *testing.T) {
	parquetReader, err := pio.NewParquetFileReader(context.Background(), fixturePath(t, "all-types.parquet"), pio.ReadOption{})
	require.NoError(t, err)
	defer pio.CloseParquetFileReader(parquetReader)

	pr := NewParquetReader(parquetReader)

	// Scan all columns looking for dictionary pages
	allColumns, err := pr.GetAllColumnChunksInfo(0)
	require.NoError(t, err)
	require.Equal(t, 57, len(allColumns))

	values, err := pr.GetPageContent(context.Background(), 0, 0, 1)
	require.NoError(t, err)
	require.Equal(t, 2, len(values))
}

// Pages in a later row group skip the earlier groups' rows, and each column chunk reads its own leaf.
func Test_GetPageContentFormatted_LaterRowGroup(t *testing.T) {
	pr := openFixture(t, "row-group.parquet")

	tests := []struct {
		name      string
		colIndex  int
		pageIndex int
		want      []string
	}{
		{"first column first page", 0, 0, []string{"the brand is: 17"}},
		{"first column last page", 0, 2, []string{"the brand is: 19"}},
		{"second column first page", 1, 0, []string{"the name is: 17"}},
		{"second column last page", 1, 2, []string{"the name is: 19"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			values, err := pr.GetPageContentFormatted(context.Background(), 1, tt.colIndex, tt.pageIndex)
			require.NoError(t, err)
			require.Equal(t, tt.want, values)
		})
	}
}
