// Package codec encodes what the driver sends (frames) and stores (segments).
package codec

import (
	"encoding/binary"
	"hash/crc32"
	"slices"
)

var castagnoli = crc32.MakeTable(crc32.Castagnoli)

// appendIntegrityChecksum appends the CRC32C of buf.
func appendIntegrityChecksum(buf []byte) []byte {
	checksum := crc32.Checksum(buf, castagnoli)
	return binary.LittleEndian.AppendUint32(buf, checksum)
}

// verifyIntegrityChecksum returns buf without its trailing CRC32C. It panics if the
// checksum is missing or wrong.
func verifyIntegrityChecksum(buf []byte) []byte {
	if len(buf) < crc32.Size {
		panic("no checksum")
	}
	payload, sum := buf[:len(buf)-crc32.Size], buf[len(buf)-crc32.Size:]
	if crc32.Checksum(payload, castagnoli) != binary.LittleEndian.Uint32(sum) {
		panic("invalid checksum")
	}
	return payload
}

// uvarint decodes a uint64 from the buffer and advances it past the consumed bytes.
// It panics if the buffer contains an invalid or incomplete varint.
func uvarint(b *[]byte) uint64 {
	d, n := binary.Uvarint(*b)
	if n <= 0 {
		panic("invalid")
	}
	*b = (*b)[n:]
	return d
}

// appendBlob appends data, length-prefixed.
func appendBlob(b, data []byte) []byte {
	b = binary.AppendUvarint(b, uint64(len(data)))
	return append(b, data...)
}

// blob decodes a length-prefixed byte slice, owned (copied), and advances b past it.
func blob(b *[]byte) []byte {
	dn := uvarint(b)
	if dn > uint64(len(*b)) {
		panic("invalid entry data length")
	}
	data := slices.Clone((*b)[:dn]) // owned: the input buffer may be reused
	*b = (*b)[dn:]
	return data
}

// u8 decodes one byte and advances the buffer past it. It panics on an empty buffer.
func u8(b *[]byte) byte {
	v := (*b)[0]
	*b = (*b)[1:]
	return v
}

// boolean decodes a bool byte (0 or 1). It panics on any other value.
func boolean(b *[]byte) bool {
	switch u8(b) {
	case 0:
		return false
	case 1:
		return true
	default:
		panic("invalid boolean")
	}
}

// appendBool appends v as one byte (see boolean).
func appendBool(b []byte, v bool) []byte {
	if v {
		return append(b, 1)
	}
	return append(b, 0)
}
