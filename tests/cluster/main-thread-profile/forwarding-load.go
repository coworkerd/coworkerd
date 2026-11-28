// The same fixed response is used for the bare-forwarder and direct controls.
package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"net"
	"net/http"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"
)

const body = `[{"value":1}]`
const request = "GET /worker-only HTTP/1.1\r\nHost: benchmark\r\n\r\n"

func upstream() {
	listener, err := net.Listen("tcp4", "127.0.0.1:0")
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(listener.Addr().String())
	log.Fatal(http.Serve(listener, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodGet || r.URL.Path != "/worker-only" {
			http.Error(w, "unexpected request", http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set("Content-Length", strconv.Itoa(len(body)))
		io.WriteString(w, body)
	})))
}

func fetch(conn net.Conn, reader *bufio.Reader) error {
	if _, err := io.WriteString(conn, request); err != nil {
		return err
	}
	line, err := reader.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "HTTP/1.1 200 ") {
		return fmt.Errorf("unexpected status %q: %v", line, err)
	}
	length := -1
	for {
		line, err := reader.ReadString('\n')
		if err != nil {
			return err
		}
		if line == "\r\n" {
			break
		}
		key, value, _ := strings.Cut(line, ":")
		if strings.EqualFold(key, "Content-Length") {
			length, err = strconv.Atoi(strings.TrimSpace(value))
			if err != nil {
				return err
			}
		}
	}
	if length != len(body) {
		return fmt.Errorf("unexpected response length %d", length)
	}
	var payload [len(body)]byte
	if _, err := io.ReadFull(reader, payload[:]); err != nil {
		return err
	}
	if string(payload[:]) != body {
		return fmt.Errorf("unexpected response %q", payload)
	}
	return nil
}

type result struct {
	count   int
	samples []int64
	err     error
}

func traffic(address string, lanes int, window time.Duration) {
	primed := make(chan error, lanes)
	start := make(chan struct{})
	done := make(chan result, lanes)
	var until time.Time
	for i := 0; i < lanes; i++ {
		go func() {
			conn, err := net.DialTimeout("tcp4", address, 5*time.Second)
			if err != nil {
				primed <- err
				return
			}
			defer conn.Close()
			reader := bufio.NewReader(conn)
			conn.SetDeadline(time.Now().Add(10 * time.Second))
			if err := fetch(conn, reader); err != nil {
				primed <- err
				return
			}
			primed <- nil
			<-start
			conn.SetDeadline(until.Add(3 * time.Second))
			var row result
			for time.Now().Before(until) {
				sent := time.Now()
				if err := fetch(conn, reader); err != nil {
					row.err = err
					break
				}
				finished := time.Now()
				if finished.After(until) {
					break
				}
				if row.count%64 == 0 {
					row.samples = append(row.samples, finished.Sub(sent).Nanoseconds())
				}
				row.count++
			}
			done <- row
		}()
	}
	for i := 0; i < lanes; i++ {
		if err := <-primed; err != nil {
			log.Fatal(err)
		}
	}
	fmt.Println("READY")
	if _, err := bufio.NewReader(os.Stdin).ReadByte(); err != nil {
		log.Fatal(err)
	}
	started := time.Now()
	until = started.Add(window)
	close(start)
	var completed int
	var latency []int64
	for i := 0; i < lanes; i++ {
		row := <-done
		if row.err != nil {
			log.Fatal(row.err)
		}
		completed += row.count
		latency = append(latency, row.samples...)
	}
	if completed == 0 {
		log.Fatal("the test completed no validated replies")
	}
	sort.Slice(latency, func(i, j int) bool { return latency[i] < latency[j] })
	if err := json.NewEncoder(os.Stdout).Encode(map[string]any{
		"replies": completed, "seconds": window.Seconds(), "elapsedSeconds": time.Since(started).Seconds(),
		"latencySamples": len(latency), "p99Us": float64(latency[(len(latency)*99-1)/100]) / 1000,
	}); err != nil {
		log.Fatal(err)
	}
	// The parent takes its last CPU reading before the process exits.
	if _, err := os.Stdin.Read(make([]byte, 1)); err != nil {
		log.Fatal(err)
	}
}

func main() {
	if len(os.Args) == 2 && os.Args[1] == "upstream" {
		upstream()
		return
	}
	if len(os.Args) != 4 {
		log.Fatal("usage: forwarding-load <address> <lanes> <duration>")
	}
	lanes, err := strconv.Atoi(os.Args[2])
	if err != nil || lanes < 1 {
		log.Fatal("invalid lane count")
	}
	window, err := time.ParseDuration(os.Args[3])
	if err != nil || window <= 0 {
		log.Fatal("invalid measurement duration")
	}
	traffic(os.Args[1], lanes, window)
}
