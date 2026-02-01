package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"sync"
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

/*
	{
	  "uuid1-here": {
	    "flagName1": false,
	    "flagName2": false
	  },
	  "uuid2-here": {
	    "flagName3": true
	  }
	}
*/
var flagStore = make(map[string]map[string]bool)

func init() {
	// init() runs automatically before main()
	flagStore["orgId1"] = map[string]bool{
		"orgId1_flag1": true,
		"orgId1_flag2": true,
	}
	flagStore["orgId2"] = map[string]bool{
		"orgId2_flag1": true,
		"orgId2_flag2": true,
	}
}

// This is a classic fan-out pattern: one producer (the /flags handler) broadcasts to many consumers (connected /stream clients).
func main() {
	/*
		clients:
		{
			"orgId1": [
				chan1 PatchEventData,
				chan2 PatchEventData,
			],
			"orgId2": [
				chan3 PatchEventData,
				chan4 PatchEventData,
			],
		}
	*/
	var clients = make(map[string][]chan PatchEventData)
	var clientsMu sync.Mutex // protects the clients map

	http.HandleFunc("/health", func(w http.ResponseWriter, r *http.Request) {
		w.Write([]byte("ok"))
	})

	/*
		Client sends a PUT request to /flags with a JSON body like this:
		{"orgId": "uuid-here", "name": "darkMode", "enabled": true}
	*/
	http.HandleFunc("/flags", func(w http.ResponseWriter, r *http.Request) {
		patchData, ok := getPatchEventData(w, r)
		if !ok {
			return
		}
		// Update the "database" (currently just in-memory cache)
		flagStore[patchData.OrgId][patchData.Name] = patchData.Enabled
		// Send the update to all connected /stream clients
		clientsMu.Lock()
		for _, clientChan := range clients[patchData.OrgId] { // Send client channels for that orgId
			clientChan <- patchData // Send data into a channel (blocks until received)
		}
		clientsMu.Unlock()
		w.WriteHeader(http.StatusOK)
	})

	http.HandleFunc("/stream", func(w http.ResponseWriter, r *http.Request) {
		var orgId, valid = checkAuth(w, r)
		if !valid {

			return // exit the handler
		}
		var flusher, ok = setHeadersGetFlusher(w)
		if !ok {
			return
		}
		sendAllFlagDataOnConnect(orgId, w, flusher)

		var clientChan = make(chan PatchEventData) // Each connected /stream client gets its own channel
		clientsMu.Lock()
		clients[orgId] = append(clients[orgId], clientChan) // Add the current client to the array of other clients in this orgId
		clientsMu.Unlock()

		defer func() {
			clientsMu.Lock()
			// Remove clientChan from the set "clients"
			var newSlice []chan PatchEventData
			for _, item := range clients[orgId] {
				if item != clientChan {
					newSlice = append(newSlice, item)
				}
			}
			if len(newSlice) == 0 {
				delete(clients, orgId)
			} else {
				clients[orgId] = newSlice
			}
			clientsMu.Unlock()
			close(clientChan)
		}()

		ticker := time.NewTicker(5 * time.Second)
		defer ticker.Stop()

		// Loop forever
		for {
			select {
			case <-r.Context().Done():
				// Client disconnect → cleanup and exit
				// defer func will run here
				fmt.Println("Client disconnected")
				return
			case patchData := <-clientChan: // Receive data from channel (blocks until data arrives)
				// Flag update → send patch event
				var jsonBytes, _ = json.Marshal(patchData)
				fmt.Fprintf(w, "event: patch\n")
				fmt.Fprintf(w, "data: %s\n\n", jsonBytes)
				flusher.Flush()
			case <-ticker.C:
				// 5-second tick → send ping to keep connection alive
				fmt.Fprintf(w, "event: ping\n")
				fmt.Fprintf(w, "data: {}\n\n")
				flusher.Flush()
			}
		}
	})

	fmt.Println("Server starting on :8080")
	http.ListenAndServe(":8080", nil)
}

func sendAllFlagDataOnConnect(orgId string, w http.ResponseWriter, flusher http.Flusher) {
	var flags []FlagData
	for name, enabled := range flagStore[orgId] {
		flags = append(flags, FlagData{Name: name, Enabled: enabled})
	}
	putData := PutEventData{
		OrgId: orgId,
		Flags: flags,
	}
	jsonBytes, _ := json.Marshal(putData)
	fmt.Fprintf(w, "event: put\n")
	fmt.Fprintf(w, "data: %s\n\n", jsonBytes)
	flusher.Flush() // flush AFTER writing
}

func setHeadersGetFlusher(w http.ResponseWriter) (http.Flusher, bool) {
	flusher, ok := w.(http.Flusher)
	if !ok {
		http.Error(w, "Streaming not supported", http.StatusInternalServerError)
		return nil, false
	}
	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache")
	w.Header().Set("Connection", "keep-alive")
	return flusher, true
}

func getPatchEventData(w http.ResponseWriter, r *http.Request) (PatchEventData, bool) {
	var patchData PatchEventData
	if r.Method != http.MethodPatch {
		http.Error(w, "Method not allowed", http.StatusMethodNotAllowed)
		return patchData, false
	}
	var err = json.NewDecoder(r.Body).Decode(&patchData)
	if err != nil {
		http.Error(w, "Invalid JSON", http.StatusBadRequest)
		return patchData, false
	}
	if flagStore[patchData.OrgId] == nil {
		flagStore[patchData.OrgId] = make(map[string]bool)
	}
	return patchData, true
}

func checkAuth(w http.ResponseWriter, r *http.Request) (string, bool) {
	var authHeader = r.Header.Get("Authorization")
	if !strings.HasPrefix(authHeader, "Bearer ") {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return "", false
	}
	var token = strings.TrimPrefix(authHeader, "Bearer ")
	// todo: check token against real database with orgId and tokens
	var DB = map[string]string{
		"orgId1_token": "orgId1",
		"orgId2_token": "orgId2",
	}
	var orgId, exists = DB[token]
	if !exists {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return "", false
	}
	return orgId, true
}
