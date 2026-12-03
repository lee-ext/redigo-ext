//go:build ignore

package redisx_test

// Legacy: original experimental Redis multiplexer.
//
// // Copyright 2014 Gary Burd
// //
// // Licensed under the Apache License, Version 2.0 (the "License"): you may
// // not use this file except in compliance with the License. You may obtain
// // a copy of the License at
// //
// //     http://www.apache.org/licenses/LICENSE-2.0
// //
// // Unless required by applicable law or agreed to in writing, software
// // distributed under the License is distributed on an "AS IS" BASIS, WITHOUT
// // WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied. See the
// // License for the specific language governing permissions and limitations
// // under the License.
//
// package redisx_test
//
// import (
// 	"net/textproto"
// 	"sync"
// 	"testing"
//
// 	"github.com/gomodule/redigo/legacy/redisx"
// 	"github.com/gomodule/redigo/redigox"
// 	"github.com/stretchr/testify/require"
// )
//
// func TestConnMux(t *testing.T) {
// 	c, err := redisx.DialTest()
// 	if err != nil {
// 		t.Fatalf("error connection to database, %v", err)
// 	}
// 	m := redisx.NewConnMux(c)
// 	defer m.Close()
//
// 	c1 := m.Get()
// 	c2 := m.Get()
// 	err = c1.Send("ECHO", "hello")
// 	require.NoError(t, err)
// 	err = c2.Send("ECHO", "world")
// 	require.NoError(t, err)
// 	c1.Flush()
// 	c2.Flush()
// 	reply, err := c1.Receive()
// 	require.NoError(t, err)
// 	s, err := redigox.String(reply)
// 	if err != nil {
// 		t.Fatal(err)
// 	}
// 	if s != "hello" {
// 		t.Fatalf("echo returned %q, want %q", s, "hello")
// 	}
// 	reply, err = c2.Receive()
// 	require.NoError(t, err)
// 	s, err = redigox.String(reply)
// 	if err != nil {
// 		t.Fatal(err)
// 	}
// 	if s != "world" {
// 		t.Fatalf("echo returned %q, want %q", s, "world")
// 	}
// 	c1.Close()
// 	c2.Close()
// }
//
// func TestConnMuxClose(t *testing.T) {
// 	c, err := redisx.DialTest()
// 	if err != nil {
// 		t.Fatalf("error connection to database, %v", err)
// 	}
// 	m := redisx.NewConnMux(c)
// 	defer m.Close()
//
// 	c1 := m.Get()
// 	c2 := m.Get()
//
// 	if err := c1.Send("ECHO", "hello"); err != nil {
// 		t.Fatal(err)
// 	}
// 	if err := c1.Close(); err != nil {
// 		t.Fatal(err)
// 	}
//
// 	if err := c2.Send("ECHO", "world"); err != nil {
// 		t.Fatal(err)
// 	}
// 	if err := c2.Flush(); err != nil {
// 		t.Fatal(err)
// 	}
//
// 	reply, err := c2.Receive()
// 	require.NoError(t, err)
// 	s, err := redigox.String(reply)
// 	if err != nil {
// 		t.Fatal(err)
// 	}
// 	if s != "world" {
// 		t.Fatalf("echo returned %q, want %q", s, "world")
// 	}
// 	c2.Close()
// }
//
// func BenchmarkConn(b *testing.B) {
// 	b.StopTimer()
// 	c, err := redisx.DialTest()
// 	if err != nil {
// 		b.Fatalf("error connection to database, %v", err)
// 	}
// 	defer c.Close()
// 	b.StartTimer()
//
// 	for i := 0; i < b.N; i++ {
// 		if _, err := c.Do("PING"); err != nil {
// 			b.Fatal(err)
// 		}
// 	}
// }
//
// func BenchmarkConnMux(b *testing.B) {
// 	b.StopTimer()
// 	c, err := redisx.DialTest()
// 	if err != nil {
// 		b.Fatalf("error connection to database, %v", err)
// 	}
// 	m := redisx.NewConnMux(c)
// 	defer m.Close()
//
// 	b.StartTimer()
//
// 	for i := 0; i < b.N; i++ {
// 		c := m.Get()
// 		if _, err := c.Do("PING"); err != nil {
// 			b.Fatal(err)
// 		}
// 		c.Close()
// 	}
// }
//
// func BenchmarkPool(b *testing.B) {
// 	b.StopTimer()
//
// 	p := redigox.Pool{Dial: redisx.DialTest, MaxIdle: 1}
// 	defer p.Close()
//
// 	// Fill the pool.
// 	c := p.Get().Raw()
// 	if err := c.Err(); err != nil {
// 		b.Fatal(err)
// 	}
// 	c.Close()
//
// 	b.StartTimer()
//
// 	for i := 0; i < b.N; i++ {
// 		c := p.Get().Raw()
// 		if _, err := c.Do("PING"); err != nil {
// 			b.Fatal(err)
// 		}
// 		c.Close()
// 	}
// }
//
// const numConcurrent = 10
//
// func BenchmarkConnMuxConcurrent(b *testing.B) {
// 	b.StopTimer()
// 	c, err := redisx.DialTest()
// 	if err != nil {
// 		b.Fatalf("error connection to database, %v", err)
// 	}
// 	defer c.Close()
//
// 	m := redisx.NewConnMux(c)
//
// 	var wg sync.WaitGroup
// 	wg.Add(numConcurrent)
//
// 	b.StartTimer()
//
// 	for i := 0; i < numConcurrent; i++ {
// 		go func() {
// 			defer wg.Done()
// 			for i := 0; i < b.N; i++ {
// 				c := m.Get()
// 				_, err := c.Do("PING")
// 				require.NoError(b, err)
// 				c.Close()
// 			}
// 		}()
// 	}
// 	wg.Wait()
// }
//
// func BenchmarkPoolConcurrent(b *testing.B) {
// 	b.StopTimer()
//
// 	p := redigox.Pool{Dial: redisx.DialTest, MaxIdle: numConcurrent}
// 	defer p.Close()
//
// 	// Fill the pool.
// 	conns := make([]redigox.Conn, numConcurrent)
// 	for i := range conns {
// 		c := p.Get().Raw()
// 		if err := c.Err(); err != nil {
// 			b.Fatal(err)
// 		}
// 		conns[i] = c
// 	}
// 	for _, c := range conns {
// 		c.Close()
// 	}
//
// 	var wg sync.WaitGroup
// 	wg.Add(numConcurrent)
//
// 	b.StartTimer()
//
// 	for i := 0; i < numConcurrent; i++ {
// 		go func() {
// 			defer wg.Done()
// 			for i := 0; i < b.N; i++ {
// 				c := p.Get().Raw()
// 				_, err := c.Do("PING")
// 				require.NoError(b, err)
// 				c.Close()
// 			}
// 		}()
// 	}
// 	wg.Wait()
// }
//
// func BenchmarkPipelineConcurrency(b *testing.B) {
// 	b.StopTimer()
// 	c, err := redisx.DialTest()
// 	if err != nil {
// 		b.Fatalf("error connection to database, %v", err)
// 	}
// 	defer c.Close()
//
// 	var wg sync.WaitGroup
// 	wg.Add(numConcurrent)
//
// 	var pipeline textproto.Pipeline
//
// 	b.StartTimer()
//
// 	for i := 0; i < numConcurrent; i++ {
// 		go func() {
// 			defer wg.Done()
// 			for i := 0; i < b.N; i++ {
// 				id := pipeline.Next()
// 				pipeline.StartRequest(id)
// 				err = c.Send("PING")
// 				require.NoError(b, err)
// 				c.Flush()
// 				pipeline.EndRequest(id)
// 				pipeline.StartResponse(id)
// 				_, err := c.Receive()
// 				require.NoError(b, err)
// 				pipeline.EndResponse(id)
// 			}
// 		}()
// 	}
// 	wg.Wait()
// }
