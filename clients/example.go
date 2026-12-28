// A Legio v1 client using only the Go standard library.
package main

import (
	"fmt"
	"io"
	"log"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"
)

func entry(method, name, key, value string) (string, error) {
	base := os.Getenv("LEGIO_URL")
	if base == "" {
		base = "http://127.0.0.1:8080"
	}
	path := "/v1/maps/" + url.PathEscape(name) + "/entries/" + url.PathEscape(key)
	req, err := http.NewRequest(method, strings.TrimSuffix(base, "/")+path, strings.NewReader(value))
	if err != nil {
		return "", err
	}
	req.Header.Set("Content-Type", "text/plain; charset=utf-8")
	if token := os.Getenv("LEGIO_HTTP_TOKEN"); token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	client := http.Client{Timeout: 15 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	res, err := client.Do(req)
	if err != nil {
		return "", err
	}
	defer res.Body.Close()
	if res.StatusCode != http.StatusOK && !(method == "PUT" && res.StatusCode == http.StatusCreated) {
		return "", fmt.Errorf("%s returned HTTP %d", method, res.StatusCode)
	}
	body, err := io.ReadAll(res.Body)
	return string(body), err
}

func main() {
	key := fmt.Sprintf("été + /?%d", time.Now().UnixNano())
	value := "Paris\n"
	if _, err := entry("PUT", "cities", key, value); err != nil {
		log.Fatal(err)
	}
	data, err := entry("GET", "cities", key, "")
	if err != nil {
		log.Fatal(err)
	}
	if data != value {
		log.Fatal("Incorrect value")
	}
	if _, err := entry("DELETE", "cities", key, ""); err != nil {
		log.Fatal(err)
	}
	fmt.Println("Legio v1 OK")
}
