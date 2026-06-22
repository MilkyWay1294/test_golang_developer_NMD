package main

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"
	"time"
)

func put(client *http.Client, urlStr string) (*http.Response, error) {
	req, err := http.NewRequest(http.MethodPut, urlStr, nil)
	if err != nil {
		return nil, err
	}
	return client.Do(req)
}

func TestQueueBroker(t *testing.T) {
	queuesMu.Lock()
	queues = make(map[string]*Queue)
	queuesMu.Unlock()

	server := httptest.NewServer(http.HandlerFunc(queueHandler))
	defer server.Close()

	client := server.Client()

	// 1. PUT and GET matching (FIFO)
	resp, err := put(client, server.URL+"/pet?v=cat")
	if err != nil {
		t.Fatalf("PUT failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}

	resp, err = put(client, server.URL+"/pet?v=dog")
	if err != nil {
		t.Fatalf("PUT failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("expected 200, got %d", resp.StatusCode)
	}

	// GET pet -> cat
	resp, err = client.Get(server.URL + "/pet")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	body, _ := io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "cat" {
		t.Errorf("expected cat, got %q", body)
	}

	// GET pet -> dog
	resp, err = client.Get(server.URL + "/pet")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	body, _ = io.ReadAll(resp.Body)
	resp.Body.Close()
	if string(body) != "dog" {
		t.Errorf("expected dog, got %q", body)
	}

	// GET pet -> 404
	resp, err = client.Get(server.URL + "/pet")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expected 404, got %d", resp.StatusCode)
	}
}

func TestQueueBrokerMissingV(t *testing.T) {
	queuesMu.Lock()
	queues = make(map[string]*Queue)
	queuesMu.Unlock()

	server := httptest.NewServer(http.HandlerFunc(queueHandler))
	defer server.Close()

	client := server.Client()

	// PUT without v param
	resp, err := put(client, server.URL+"/pet")
	if err != nil {
		t.Fatalf("PUT failed: %v", err)
	}
	if resp.StatusCode != http.StatusBadRequest {
		t.Errorf("expected 400, got %d", resp.StatusCode)
	}
}

func TestQueueBrokerTimeout(t *testing.T) {
	queuesMu.Lock()
	queues = make(map[string]*Queue)
	queuesMu.Unlock()

	server := httptest.NewServer(http.HandlerFunc(queueHandler))
	defer server.Close()

	client := server.Client()

	// GET pet?timeout=1 -> should block and return 404 after 1s
	start := time.Now()
	resp, err := client.Get(server.URL + "/pet?timeout=1")
	if err != nil {
		t.Fatalf("GET failed: %v", err)
	}
	duration := time.Since(start)

	if resp.StatusCode != http.StatusNotFound {
		t.Errorf("expected 404, got %d", resp.StatusCode)
	}
	if duration < 900*time.Millisecond {
		t.Errorf("expected request to wait ~1s, waited %v", duration)
	}
}

func TestQueueBrokerTimeoutSuccess(t *testing.T) {
	queuesMu.Lock()
	queues = make(map[string]*Queue)
	queuesMu.Unlock()

	server := httptest.NewServer(http.HandlerFunc(queueHandler))
	defer server.Close()

	client := server.Client()

	var wg sync.WaitGroup
	wg.Add(1)
	var gotMsg string
	var gotCode int

	go func() {
		defer wg.Done()
		resp, err := client.Get(server.URL + "/pet?timeout=3")
		if err != nil {
			t.Errorf("GET failed: %v", err)
			return
		}
		gotCode = resp.StatusCode
		body, _ := io.ReadAll(resp.Body)
		resp.Body.Close()
		gotMsg = string(body)
	}()

	// Wait 100ms then PUT
	time.Sleep(100 * time.Millisecond)
	resp, err := put(client, server.URL+"/pet?v=bird")
	if err != nil {
		t.Fatalf("PUT failed: %v", err)
	}
	if resp.StatusCode != http.StatusOK {
		t.Errorf("PUT status %d", resp.StatusCode)
	}

	wg.Wait()

	if gotCode != http.StatusOK {
		t.Errorf("expected GET 200, got %d", gotCode)
	}
	if gotMsg != "bird" {
		t.Errorf("expected bird, got %q", gotMsg)
	}
}

func TestQueueBrokerFIFOOrderWaiters(t *testing.T) {
	queuesMu.Lock()
	queues = make(map[string]*Queue)
	queuesMu.Unlock()

	server := httptest.NewServer(http.HandlerFunc(queueHandler))
	defer server.Close()

	client := server.Client()

	var wg sync.WaitGroup
	results := make([]string, 3)
	codes := make([]int, 3)

	// Launch 3 receivers
	for i := 0; i < 3; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			resp, err := client.Get(server.URL + "/role?timeout=5")
			if err != nil {
				t.Errorf("GET %d failed: %v", idx, err)
				return
			}
			codes[idx] = resp.StatusCode
			body, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			results[idx] = string(body)
		}(i)
		time.Sleep(50 * time.Millisecond)
	}

	// Now send 3 PUTs in a specific order
	vals := []string{"manager", "developer", "intern"}
	for _, val := range vals {
		resp, err := put(client, server.URL+"/role?v="+url.QueryEscape(val))
		if err != nil {
			t.Fatalf("PUT %s failed: %v", val, err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Errorf("PUT status %d", resp.StatusCode)
		}
		time.Sleep(20 * time.Millisecond)
	}

	wg.Wait()

	for i := 0; i < 3; i++ {
		if codes[i] != http.StatusOK {
			t.Errorf("expected waiter %d to get status 200, got %d", i, codes[i])
		}
		if results[i] != vals[i] {
			t.Errorf("expected waiter %d to get %q, got %q", i, vals[i], results[i])
		}
	}
}

func TestQueueBrokerMethodNotAllowed(t *testing.T) {
	queuesMu.Lock()
	queues = make(map[string]*Queue)
	queuesMu.Unlock()

	server := httptest.NewServer(http.HandlerFunc(queueHandler))
	defer server.Close()

	client := server.Client()

	req, _ := http.NewRequest("DELETE", server.URL+"/pet", nil)
	resp, err := client.Do(req)
	if err != nil {
		t.Fatalf("Request failed: %v", err)
	}
	if resp.StatusCode != http.StatusMethodNotAllowed {
		t.Errorf("expected 405, got %d", resp.StatusCode)
	}
}

func TestQueueBrokerClientCancel(t *testing.T) {
	queuesMu.Lock()
	queues = make(map[string]*Queue)
	queuesMu.Unlock()

	server := httptest.NewServer(http.HandlerFunc(queueHandler))
	defer server.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, http.MethodGet, server.URL+"/pet?timeout=5", nil)

	client := server.Client()
	
	errChan := make(chan error, 1)
	go func() {
		resp, err := client.Do(req)
		if err != nil {
			errChan <- err
			return
		}
		resp.Body.Close()
		errChan <- nil
	}()

	// Wait for the waiter to be registered
	time.Sleep(100 * time.Millisecond)

	q := getQueue("pet")
	q.mu.Lock()
	waitersLenBefore := len(q.waiters)
	q.mu.Unlock()

	if waitersLenBefore != 1 {
		t.Errorf("expected 1 waiter, got %d", waitersLenBefore)
	}

	// Cancel the context / disconnect the client
	cancel()

	// Wait for the cleanup to happen
	time.Sleep(100 * time.Millisecond)

	q.mu.Lock()
	waitersLenAfter := len(q.waiters)
	q.mu.Unlock()

	if waitersLenAfter != 0 {
		t.Errorf("expected 0 waiters after cancel, got %d", waitersLenAfter)
	}
}
