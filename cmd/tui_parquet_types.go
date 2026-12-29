package cmd

import (
	"github.com/parquet-tools/parquet-go/format"
)

// parsePhysicalType converts a string to format.Type
func parsePhysicalType(typeStr string) format.Type {
	switch typeStr {
	case "BOOLEAN":
		return format.Type_BOOLEAN
	case "INT32":
		return format.Type_INT32
	case "INT64":
		return format.Type_INT64
	case "INT96":
		return format.Type_INT96
	case "FLOAT":
		return format.Type_FLOAT
	case "DOUBLE":
		return format.Type_DOUBLE
	case "BYTE_ARRAY":
		return format.Type_BYTE_ARRAY
	case "FIXED_LEN_BYTE_ARRAY":
		return format.Type_FIXED_LEN_BYTE_ARRAY
	default:
		return format.Type_BYTE_ARRAY // Default fallback
	}
}

// parseCompressionCodec converts a string to format.CompressionCodec
func parseCompressionCodec(codecStr string) format.CompressionCodec {
	switch codecStr {
	case "UNCOMPRESSED":
		return format.CompressionCodec_UNCOMPRESSED
	case "SNAPPY":
		return format.CompressionCodec_SNAPPY
	case "GZIP":
		return format.CompressionCodec_GZIP
	case "LZO":
		return format.CompressionCodec_LZO
	case "BROTLI":
		return format.CompressionCodec_BROTLI
	case "LZ4":
		return format.CompressionCodec_LZ4
	case "ZSTD":
		return format.CompressionCodec_ZSTD
	case "LZ4_RAW":
		return format.CompressionCodec_LZ4_RAW
	default:
		return format.CompressionCodec_UNCOMPRESSED // Default fallback
	}
}
