// Copyright 2012 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package redigox

import (
	"bufio"
	"io"
	"slices"
	"strconv"
)

const maxRESPDepth = 512

type protocolError string

func (e protocolError) Error() string {
	return "redigox: " + string(e) + " (possible server error or unsupported concurrent read by application)"
}

var (
	okData   = Value{raw: []byte("+OK\r\n")}
	pongData = Value{raw: []byte("+PONG\r\n")}
	nullData = Value{raw: []byte("$-1\r\n")}
)

func readRESP2(reader *bufio.Reader) (Value, error) {
	raw, err := readRESPFrame(reader, nil, false, 0)
	return Value{raw: raw}, err
}

// readRESPFrame appends one complete value, preserving its wire encoding.
func readRESPFrame(reader *bufio.Reader, raw []byte, resp3 bool, depth int) ([]byte, error) {
	if depth > maxRESPDepth {
		return nil, protocolError("reply nesting is too deep")
	}
	raw, line, err := appendRESPLine(reader, raw)
	if err != nil {
		return nil, err
	}

	kind, payload := DataKind(line[0]), line[1:]
	switch kind {
	case KindSimpleStr, KindSimpleErr:
		return raw, nil
	case KindInt64:
		if _, err := parseRESPInteger(payload); err != nil {
			return nil, err
		}
		return raw, nil
	case KindBulkStr, KindArray:
		switch stringView(payload) {
		case "-1":
			return raw, nil
		case "?":
			if resp3 {
				if kind == KindBulkStr {
					return readRESP3Chunks(reader, raw)
				}
				return readRESPItems(reader, raw, kind, resp3Streamed, true, depth)
			}
		}
		length, err := parseRESPLength(payload)
		if err != nil {
			return nil, err
		}
		if kind == KindBulkStr {
			return appendRESPBlob(reader, raw, length)
		}
		return readRESPItems(reader, raw, kind, length, resp3, depth)
	default:
		if !resp3 {
			return nil, protocolError("unexpected response line")
		}
		return readRESP3Extra(reader, raw, kind, payload, depth)
	}
}

// appendRESPLine returns both the expanded frame and its new header without CRLF.
func appendRESPLine(reader *bufio.Reader, raw []byte) ([]byte, []byte, error) {
	start := len(raw)
	line, err := reader.ReadSlice('\n')
	if start == 0 && err == nil {
		switch stringView(line) {
		case "+OK\r\n":
			return okData.raw, okData.raw[:3], nil
		case "+PONG\r\n":
			return pongData.raw, pongData.raw[:5], nil
		case "$-1\r\n":
			return nullData.raw, nullData.raw[:3], nil
		}
	}
	raw = append(raw, line...)
	for err == bufio.ErrBufferFull {
		line, err = reader.ReadSlice('\n')
		raw = append(raw, line...)
	}
	if err != nil {
		return nil, nil, err
	}
	end := len(raw) - 2
	if end <= start || raw[end] != '\r' {
		return nil, nil, protocolError("bad response line terminator")
	}
	return raw, raw[start:end], nil
}

func readRESPItems(reader *bufio.Reader, raw []byte, kind DataKind, count int, resp3 bool, depth int) ([]byte, error) {
	for i := 0; i < count || count == resp3Streamed; i++ {
		if count == resp3Streamed {
			prefix, err := reader.Peek(1)
			if err != nil {
				return nil, err
			}
			if prefix[0] == '.' {
				frame, line, err := appendRESPLine(reader, raw)
				if err != nil {
					return nil, err
				}
				if stringView(line) != "." || (kind == KindMap && i%2 != 0) {
					return nil, protocolError("invalid RESP aggregate terminator")
				}
				return frame, nil
			}
		}
		var err error
		raw, err = readRESPFrame(reader, raw, resp3, depth+1)
		if err != nil {
			return nil, err
		}
	}
	return raw, nil
}

func parseRESPLength(payload []byte) (int, error) {
	length, err := strconv.ParseUint(string(payload), 10, strconv.IntSize-1)
	if err != nil {
		return 0, protocolError("invalid length")
	}
	return int(length), nil
}

func parseRESPInteger(payload []byte) (int64, error) {
	value, err := strconv.ParseInt(string(payload), 10, 64)
	if err != nil {
		return 0, protocolError("invalid integer")
	}
	return value, nil
}

func appendRESPBlob(reader *bufio.Reader, raw []byte, length int) ([]byte, error) {
	// Allocate as bytes arrive rather than trusting an advertised large length.
	for length > 0 {
		n := min(length, 32*1024)
		start := len(raw)
		raw = slices.Grow(raw, n)[:start+n]
		if _, err := io.ReadFull(reader, raw[start:]); err != nil {
			return nil, err
		}
		length -= n
	}
	ending, err := reader.Peek(2)
	if err != nil {
		return nil, err
	}
	if stringView(ending) != "\r\n" {
		return nil, protocolError("bad bulk string format")
	}
	if _, err := reader.Discard(2); err != nil {
		return nil, err
	}
	return append(raw, respCRLF...), nil
}
