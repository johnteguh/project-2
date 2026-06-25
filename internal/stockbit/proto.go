package stockbit

import (
	"bytes"
	"encoding/binary"
	"errors"
	"math"
)

type Field struct {
	Num int
	WT int
	Val uint64
	Data []byte
}

func encVarint(v uint64) []byte {
	var out []byte
	for v > 0x7f { out = append(out, byte(v&0x7f|0x80)); v >>= 7 }
	out = append(out, byte(v))
	return out
}
func encString(field int, s string) []byte {
	b := []byte(s)
	return bytes.Join([][]byte{encVarint(uint64(field<<3|2)), encVarint(uint64(len(b))), b}, nil)
}
func encNested(field int, b []byte) []byte {
	return bytes.Join([][]byte{encVarint(uint64(field<<3|2)), encVarint(uint64(len(b))), b}, nil)
}
func decVarint(b []byte, i int) (uint64, int, error) {
	var v uint64; var shift uint
	for i < len(b) {
		x := b[i]; i++
		v |= uint64(x&0x7f) << shift
		if x&0x80 == 0 { return v, i, nil }
		shift += 7
		if shift > 63 { return 0, i, errors.New("varint overflow") }
	}
	return 0, i, errors.New("eof")
}
func parseFields(b []byte) []Field {
	var fs []Field
	i := 0
	for i < len(b) {
		tag, ni, err := decVarint(b, i); if err != nil { break }
		i = ni
		fn, wt := int(tag>>3), int(tag&7)
		switch wt {
		case 0:
			v, ni, err := decVarint(b, i); if err != nil { return fs }
			fs = append(fs, Field{Num:fn, WT:wt, Val:v}); i=ni
		case 1:
			if i+8 > len(b) { return fs }
			fs=append(fs, Field{Num:fn, WT:wt, Data:b[i:i+8]}); i+=8
		case 2:
			l, ni, err := decVarint(b, i); if err != nil { return fs }
			i=ni; end:=i+int(l); if end>len(b) { return fs }
			fs=append(fs, Field{Num:fn, WT:wt, Data:b[i:end]}); i=end
		case 5:
			if i+4 > len(b) { return fs }
			fs=append(fs, Field{Num:fn, WT:wt, Data:b[i:i+4]}); i+=4
		default:
			return fs
		}
	}
	return fs
}
func readFloat64LE(b []byte) float64 {
	if len(b)<8 { return 0 }
	return math.Float64frombits(binary.LittleEndian.Uint64(b[:8]))
}
