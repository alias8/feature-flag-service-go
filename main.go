package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"
)

type FlagData struct {
	Name    string `json:"name"`
	Enabled bool   `json:"enabled"`
}

// PutEventData
// {"orgId": "uuid-here", "flags": [{"name": "darkMode", "enabled": true}]}
type PutEventData struct {
	OrgId string     `json:"orgId"`
	Flags []FlagData `json:"flags"`
}

// PatchEventData
//
//	{"orgId": "uuid-here", "name": "darkMode", "enabled": false}
type PatchEventData struct {
	OrgId   string `json:"orgId"`
	Name    string `json:"name"`
	Enabled bool   `json:"enabled"`
}

func main() {
	apiTokenSecret := "secret-api-key"

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	})

	http.HandleFunc("/stream", func(w http.ResponseWriter, r *http.Request) {
		if !checkAuth(w, r, apiTokenSecret) {
			return // exit the handler
		}
		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")

		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "Streaming not supported", http.StatusInternalServerError)
			return
		}
		putData := PutEventData{
			OrgId: "550e8400-e29b-41d4-a716-446655440000",
			Flags: []FlagData{
				{Name: "darkMode", Enabled: true},
				{Name: "betaFeature", Enabled: false},
			},
		}
		jsonBytes, _ := json.Marshal(putData)
		fmt.Fprintf(w, "event: put\n")
		fmt.Fprintf(w, "data: %s\n\n", jsonBytes)
		flusher.Flush() // flush AFTER writing

		for {
			select {
			case <-r.Context().Done():
				// Client disconnected
				fmt.Println("Client disconnected")
				return
			default:
				// Send ping
				fmt.Fprintf(w, "event: ping\n")
				fmt.Fprintf(w, "data: {}\n\n")
				flusher.Flush()
				time.Sleep(5 * time.Second)
			}
		}
	})

	fmt.Println("Server starting on :8080")
	http.ListenAndServe(":8080", nil)
}

func checkAuth(w http.ResponseWriter, r *http.Request, secret string) bool {
	authHeader := r.Header.Get("Authorization")
	if !strings.HasPrefix(authHeader, "Bearer ") {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return false
	}
	token := strings.TrimPrefix(authHeader, "Bearer ")
	if token != secret {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return false
	}
	return true
}
