package main

import (
	"encoding/json"
	"fmt"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	"gorm.io/driver/postgres"
	"gorm.io/gorm"
)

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
//var flagStore = make(map[string]map[string]bool)
var db *gorm.DB

func init() {
	var err error
	db, err = gorm.Open(postgres.Open(os.Getenv("DATABASE_URL")), &gorm.Config{})
	if err != nil {
		panic(err)
	}

	// AutoMigrate creates/updates tables based on your structs
	err = db.AutoMigrate(&Organization{}, &ApiKey{}, &Flag{})
	if err != nil {
		panic(err)
	}

	// Seed test data (only creates if not exists)
	seedData()

	fmt.Println("Connected to database and migrated")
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
		Client sends a PATCH request to /flags with a JSON body like this:
		{"name": "darkMode", "enabled": true}
	*/
	http.HandleFunc("/flags", func(w http.ResponseWriter, r *http.Request) {
		var orgId, valid = checkAuth(w, r)
		if !valid {

			return // exit the handler
		}
		patchData, ok := getPatchEventData(w, r, orgId)
		if !ok {
			return
		}

		flag := Flag{Name: patchData.Name, Enabled: patchData.Enabled, OrgID: orgId}
		result := db.Where("org_id = ? AND name = ?", orgId, patchData.Name).
			Assign(Flag{Enabled: patchData.Enabled}).
			FirstOrCreate(&flag)

		if result.Error != nil {
			fmt.Println("Database error:", result.Error)
			http.Error(w, "Internal server error", http.StatusInternalServerError)
			return
		}
		// Send the update to all connected /stream clients
		clientsMu.Lock()
		for _, clientChan := range clients[orgId] { // Send client channels for that orgId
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
		var okSendAllFlagDataOnConnect = sendAllFlagDataOnConnect(orgId, w, flusher)
		if !okSendAllFlagDataOnConnect {
			return
		}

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

func sendAllFlagDataOnConnect(orgId string, w http.ResponseWriter, flusher http.Flusher) bool {
	var flags []Flag
	result := db.Where("org_id = ?", orgId).Find(&flags)
	if result.Error != nil {
		fmt.Println("Database error:", result.Error)
		http.Error(w, "Internal server error", http.StatusInternalServerError)
		return false
	}

	var flagData []FlagData
	for _, item := range flags {
		flagData = append(flagData, FlagData{Name: item.Name, Enabled: item.Enabled})
	}

	putData := PutEventData{
		OrgId: orgId,
		Flags: flagData,
	}
	jsonBytes, _ := json.Marshal(putData)
	fmt.Fprintf(w, "event: put\n")
	fmt.Fprintf(w, "data: %s\n\n", jsonBytes)
	flusher.Flush() // flush AFTER writing
	return true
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

func getPatchEventData(w http.ResponseWriter, r *http.Request, orgId string) (PatchEventData, bool) {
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
	return patchData, true
}

func checkAuth(w http.ResponseWriter, r *http.Request) (string, bool) {
	var authHeader = r.Header.Get("Authorization")
	if !strings.HasPrefix(authHeader, "Bearer ") {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return "", false
	}
	var token = strings.TrimPrefix(authHeader, "Bearer ")
	var apiKey ApiKey
	result := db.Where("token = ?", token).First(&apiKey)
	if result.Error != nil {
		http.Error(w, "Unauthorized", http.StatusUnauthorized)
		return "", false
	}
	return apiKey.OrgID, true
}
