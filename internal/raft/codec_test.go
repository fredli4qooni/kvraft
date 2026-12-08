package raft

import (
	"encoding/binary"
	"errors"
	"reflect"
	"testing"
)

func TestEncodeDecodeEntryRoundTrip(t *testing.T) {
	cases := []Entry{
		{Term: 0, Index: 0, Type: EntryNormal, Data: nil},
		{Term: 1, Index: 1, Type: EntryNoOp, Data: []byte{}},
		{Term: 42, Index: 1001, Type: EntryNormal, Data: []byte("put:hello=world")},
		{Term: 999, Index: 50000, Type: EntryConfChange, Data: []byte{0x01, 0x02, 0xff}},
	}

	for _, want := range cases {
		encoded := EncodeEntry(want)
		got, consumed, err := DecodeEntry(encoded)
		if err != nil {
			t.Fatalf("DecodeEntry(%+v) error = %v", want, err)
		}
		if consumed != len(encoded) {
			t.Fatalf("consumed = %d, want %d", consumed, len(encoded))
		}
		// Empty slice normalizes to nil on decode.
		if len(want.Data) == 0 {
			want.Data = nil
		}
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("DecodeEntry() = %+v, want %+v", got, want)
		}
	}
}

func TestDecodeEntryErrors(t *testing.T) {
	valid := EncodeEntry(Entry{Term: 7, Index: 15, Type: EntryNormal, Data: []byte("payload")})

	// Truncated header.
	if _, _, err := DecodeEntry(valid[:4]); !errors.Is(err, ErrCorruptedData) {
		t.Fatalf("truncated header error = %v, want ErrCorruptedData", err)
	}

	// Truncated payload.
	if _, _, err := DecodeEntry(valid[:len(valid)-1]); !errors.Is(err, ErrCorruptedData) {
		t.Fatalf("truncated payload error = %v, want ErrCorruptedData", err)
	}

	// Bit flip in payload (CRC mismatch).
	corruptPayload := append([]byte(nil), valid...)
	corruptPayload[len(corruptPayload)-1] ^= 0x01
	if _, _, err := DecodeEntry(corruptPayload); !errors.Is(err, ErrCorruptedData) {
		t.Fatalf("corrupted payload error = %v, want ErrCorruptedData", err)
	}

	// Undersized length header.
	badLen := append([]byte(nil), valid...)
	binary.BigEndian.PutUint32(badLen[0:4], 3)
	if _, _, err := DecodeEntry(badLen); !errors.Is(err, ErrCorruptedData) {
		t.Fatalf("undersized length error = %v, want ErrCorruptedData", err)
	}

	// Oversized length header.
	oversized := append([]byte(nil), valid...)
	binary.BigEndian.PutUint32(oversized[0:4], maxEntryFramePayload+1)
	if _, _, err := DecodeEntry(oversized); !errors.Is(err, ErrCorruptedData) {
		t.Fatalf("oversized length error = %v, want ErrCorruptedData", err)
	}

	// Unknown EntryType with valid CRC.
	unknownType := EncodeEntry(Entry{Term: 1, Index: 1, Type: EntryType(99), Data: []byte("x")})
	if _, _, err := DecodeEntry(unknownType); !errors.Is(err, ErrCorruptedData) {
		t.Fatalf("unknown entry type error = %v, want ErrCorruptedData", err)
	}
}

func FuzzDecodeEntry(f *testing.F) {
	f.Add(EncodeEntry(Entry{Term: 1, Index: 1, Type: EntryNormal, Data: []byte("seed")}))
	f.Add(EncodeEntry(Entry{Term: 5, Index: 9, Type: EntryNoOp}))
	f.Add([]byte{})
	f.Add([]byte{0x00, 0x00, 0x00, 0x11, 0xff, 0xff, 0xff, 0xff})

	f.Fuzz(func(t *testing.T, data []byte) {
		entry, n, err := DecodeEntry(data)
		if err != nil {
			if n != 0 {
				t.Fatalf("DecodeEntry returned n=%d on error %v", n, err)
			}
			return
		}
		if n <= 0 || n > len(data) {
			t.Fatalf("invalid consumed length n=%d for input len=%d", n, len(data))
		}
		reencoded := EncodeEntry(entry)
		roundTrip, n2, err2 := DecodeEntry(reencoded)
		if err2 != nil {
			t.Fatalf("re-decode failed: %v", err2)
		}
		if n2 != len(reencoded) || !reflect.DeepEqual(roundTrip, entry) {
			t.Fatalf("round-trip mismatch: got %+v (%d), want %+v (%d)", roundTrip, n2, entry, len(reencoded))
		}
	})
}
