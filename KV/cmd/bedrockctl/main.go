package main

import (
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	storeURL = "http://127.0.0.1:8080/kv"
	usage    = "Usage: bedrockctl get | bedrockctl put <key> <value> | bedrockctl delete <key>"
)

func main() {
	if err := run(os.Args[1:]); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func run(args []string) error {
	var req *http.Request
	var err error
	switch {
	case len(args) == 0 || len(args) == 1 && (args[0] == "-h" || args[0] == "--help"):
		fmt.Println(usage)
		return nil
	case len(args) == 1 && args[0] == "get":
		req, err = http.NewRequest(http.MethodGet, storeURL, nil)
	case len(args) == 3 && args[0] == "put" && args[1] != "":
		key := url.PathEscape(args[1])
		if key == "." || key == ".." {
			key = strings.ReplaceAll(key, ".", "%2E")
		}
		req, err = http.NewRequest(http.MethodPut, storeURL+"/"+key, strings.NewReader(args[2]))
	case len(args) == 2 && args[0] == "delete" && args[1] != "":
		key := url.PathEscape(args[1])
		if key == "." || key == ".." {
			key = strings.ReplaceAll(key, ".", "%2E")
		}
		req, err = http.NewRequest(http.MethodDelete, storeURL+"/"+key, nil)
	default:
		return fmt.Errorf("invalid arguments\n%s", usage)
	}
	if err != nil {
		return err
	}

	client := &http.Client{Timeout: 10 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("server returned %s", resp.Status)
	}
	_, err = io.Copy(os.Stdout, resp.Body)
	return err
}
