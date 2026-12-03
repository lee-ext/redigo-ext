// Package legacy collects retired implementations and compatibility helpers.
package legacy

import (
	"bytes"
	"fmt"
	"net/url"
)

// URLCredentials accepts a lone user-info value as a password, matching redis-cli.
func URLCredentials(user *url.Userinfo) (username, password string, ok bool) {
	if user == nil {
		return "", "", false
	}
	username = user.Username()
	if password, ok = user.Password(); ok {
		return username, password, true
	}
	return "", username, username != ""
}

// FormatArgument encodes arguments outside the client's native RESP type cases.
func FormatArgument(arg any) []byte {
	var buf bytes.Buffer
	fmt.Fprint(&buf, arg)
	return buf.Bytes()
}
