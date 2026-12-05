//nolint:unused // The RESP3 decoder is kept separate until connections support negotiation.
package redigox

import (
	"bufio"
	"strconv"
)

const resp3Streamed = -1

// readRESP3 reads one value or push and preserves its wire encoding.
func readRESP3(reader *bufio.Reader) (Value, error) {
	raw, err := readRESPFrame(reader, nil, true, 0)
	return Value{raw: raw}, err
}

func readRESP3Extra(reader *bufio.Reader, raw []byte, kind DataKind, payload []byte, depth int) ([]byte, error) {
	switch kind {
	case KindNull:
		if len(payload) != 0 {
			return nil, protocolError("invalid RESP3 null")
		}
	case KindBool:
		switch stringView(payload) {
		case "t", "f":
		default:
			return nil, protocolError("invalid RESP3 boolean")
		}
	case KindFloat64:
		if _, err := strconv.ParseFloat(string(payload), 64); err != nil {
			return nil, protocolError("invalid RESP3 double")
		}
	case KindBigNum:
		if len(payload) != 0 && (payload[0] == '+' || payload[0] == '-') {
			payload = payload[1:]
		}
		if len(payload) == 0 {
			return nil, protocolError("invalid RESP3 big number")
		}
		for _, digit := range payload {
			if digit < '0' || digit > '9' {
				return nil, protocolError("invalid RESP3 big number")
			}
		}
	case KindBulkErr, KindVerbatimStr:
		length, err := parseRESPLength(payload)
		if err != nil {
			return nil, err
		}
		start := len(raw)
		raw, err = appendRESPBlob(reader, raw, length)
		if err != nil {
			return nil, err
		}
		if kind == KindVerbatimStr && (length < 4 || raw[start+3] != ':') {
			return nil, protocolError("invalid RESP3 verbatim string")
		}
	case KindSet, KindMap, KindPush, KindAttributes:
		count, err := dataItemCount(kind, payload)
		if err != nil {
			return nil, err
		}
		return readRESPItems(reader, raw, kind, count, true, depth)
	default:
		return nil, protocolError("unexpected RESP3 type")
	}
	return raw, nil
}

func readRESP3Chunks(reader *bufio.Reader, raw []byte) ([]byte, error) {
	for {
		frame, line, err := appendRESPLine(reader, raw)
		if err != nil {
			return nil, err
		}
		if line[0] != ';' {
			return nil, protocolError("invalid RESP3 blob chunk")
		}
		length, err := parseRESPLength(line[1:])
		if err != nil || length == 0 {
			return frame, err
		}
		raw, err = appendRESPBlob(reader, frame, length)
		if err != nil {
			return nil, err
		}
	}
}

func parseRESP3AggregateLength(payload []byte, allowStreamed bool) (int, error) {
	if allowStreamed && stringView(payload) == "?" {
		return resp3Streamed, nil
	}
	return parseRESPLength(payload)
}
