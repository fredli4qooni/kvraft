package raft

import (
	"encoding/binary"
	"fmt"
	"hash/crc32"
)

const (
	entryFrameHeaderSize   = 4 + 4 // uint32 length + uint32 crc32c
	entryPayloadHeaderSize = 8 + 8 + 1
	// maxEntryFramePayload caps a single framed entry payload at 64 MiB to prevent unbounded allocations.
	maxEntryFramePayload = 64 * 1024 * 1024
)

var castagnoliTable = crc32.MakeTable(crc32.Castagnoli)

// EncodeEntry serializes e into a length-prefixed, CRC32C-protected binary frame:
// [len u32][crc32c u32][term u64][index u64][type u8][data...].
func EncodeEntry(e Entry) []byte {
	payloadLen := entryPayloadHeaderSize + len(e.Data)
	buf := make([]byte, entryFrameHeaderSize+payloadLen)

	binary.BigEndian.PutUint32(buf[0:4], uint32(payloadLen))
	payload := buf[entryFrameHeaderSize:]
	binary.BigEndian.PutUint64(payload[0:8], e.Term)
	binary.BigEndian.PutUint64(payload[8:16], e.Index)
	payload[16] = byte(e.Type)
	copy(payload[17:], e.Data)

	crc := crc32.Checksum(payload, castagnoliTable)
	binary.BigEndian.PutUint32(buf[4:8], crc)
	return buf
}

// DecodeEntry decodes a binary frame produced by EncodeEntry, returning the entry,
// total bytes consumed, or an error if the buffer is truncated or corrupted.
func DecodeEntry(b []byte) (Entry, int, error) {
	if len(b) < entryFrameHeaderSize {
		return Entry{}, 0, fmt.Errorf("%w: truncated frame header (%d bytes)", ErrCorruptedData, len(b))
	}

	rawLen := binary.BigEndian.Uint32(b[0:4])
	if rawLen < entryPayloadHeaderSize || rawLen > maxEntryFramePayload {
		return Entry{}, 0, fmt.Errorf("%w: invalid payload length %d", ErrCorruptedData, rawLen)
	}
	payloadLen := int(rawLen)

	totalLen := entryFrameHeaderSize + payloadLen
	if len(b) < totalLen {
		return Entry{}, 0, fmt.Errorf("%w: truncated payload (have %d, need %d)", ErrCorruptedData, len(b), totalLen)
	}

	expectedCRC := binary.BigEndian.Uint32(b[4:8])
	payload := b[entryFrameHeaderSize:totalLen]
	actualCRC := crc32.Checksum(payload, castagnoliTable)
	if actualCRC != expectedCRC {
		return Entry{}, 0, fmt.Errorf("%w: crc mismatch (got 0x%08x, want 0x%08x)", ErrCorruptedData, actualCRC, expectedCRC)
	}

	entryType := EntryType(payload[16])
	switch entryType {
	case EntryNormal, EntryConfChange, EntryNoOp:
	default:
		return Entry{}, 0, fmt.Errorf("%w: unknown entry type %d", ErrCorruptedData, entryType)
	}

	dataLen := payloadLen - entryPayloadHeaderSize
	var data []byte
	if dataLen > 0 {
		data = make([]byte, dataLen)
		copy(data, payload[17:])
	}

	entry := Entry{
		Term:  binary.BigEndian.Uint64(payload[0:8]),
		Index: binary.BigEndian.Uint64(payload[8:16]),
		Type:  entryType,
		Data:  data,
	}
	return entry, totalLen, nil
}
