// Copyright 2012 Gary Burd
//
// Licensed under the Apache License, Version 2.0 (the "License"): you may
// not use this file except in compliance with the License. You may obtain
// a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// License for the specific language governing permissions and limitations
// under the License.

package redigox

import (
	"fmt"
	"os"
	"sync/atomic"
)

var errorHandler atomic.Pointer[func(error)]

// SetErrorHandler sets the handler for cleanup and background errors.
// By default, errors are written to standard error.
// A nil handler disables reporting. The handler may be called concurrently.
func SetErrorHandler(handler func(error)) {
	errorHandler.Store(&handler)
}

func reportError(err error) {
	if err == nil {
		return
	}
	if handler := errorHandler.Load(); handler == nil {
		// Reporting a stderr failure here would recurse into the same handler.
		_, _ = fmt.Fprintln(os.Stderr, err)
	} else if *handler != nil {
		(*handler)(err)
	}
}
