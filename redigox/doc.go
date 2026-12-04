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

// Package redigox provides typed Redis and Valkey queries, pooling, and cluster
// support. Use Dial for a direct query connection, DialPool for standalone
// pooling, or DialCluster to discover cluster nodes. Close borrowed connections
// after use. Use one connection per goroutine for concurrent queries.
//
// # Commands and pipelines
//
// QueryConn.Cmd executes a command and returns a Result. Convert its reply with
// Get, GetSlice, GetMap, or a tuple method, or use Result.Err for write commands
// whose reply is not needed.
//
//	value, present, err := conn.Cmd("GET", "user:42:name").Get[string]()
//
// Use QueryConn.Send and QueryConn.Flush to send a batch, followed by one
// QueryConn.Receive call per reply. A connection supports one concurrent
// receiver and one sender. Cmd and Close require exclusive use.
//
// # Pub/Sub and Streams
//
// GetPubSub and GetStream acquire dedicated connections from a Pool or Cluster.
// Publish from a separate QueryConn. A blocking Stream read occupies its
// connection until it returns.
//
// # Errors and metrics
//
// Redis errors are returned as Error. QueryConn.Err reports connection failures,
// and Pool.Stats and Cluster.Stats report pool usage.
package redigox
