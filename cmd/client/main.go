package main

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"os"
	"os/signal"
	"path"
	"sync"
	"syscall"
	"time"

	"github.com/pkg/sftp"
	"golang.org/x/crypto/ssh"
)

func main() {
	// Get SFTP To Go URL from environment
	rawurl := os.Getenv("SFTP_URL")
	if rawurl == "" {
		rawurl = "sftp://foo:pass@localhost"
	}

	parsedUrl, err := url.Parse(rawurl)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to parse SFTP To Go URL: %s\n", err)
		os.Exit(1)
	}

	// Get user name and pass
	user := parsedUrl.User.Username()
	pass, _ := parsedUrl.User.Password()

	// Parse Host and Port
	host := parsedUrl.Host
	// Default SFTP port
	port := 22

	fmt.Fprintf(os.Stdout, "Connecting to %s ...\n", host)

	var auths []ssh.AuthMethod

	// Use password authentication if provided
	if pass != "" {
		auths = append(auths, ssh.Password(pass))
	}

	// Initialize client configuration
	config := ssh.ClientConfig{
		User:            user,
		Auth:            auths,
		HostKeyCallback: ssh.InsecureIgnoreHostKey(),
	}

	addr := fmt.Sprintf("%s:%d", host, port)

	// Connect to server
	conn, err := ssh.Dial("tcp", addr, &config)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to connecto to [%s]: %v\n", addr, err)
		os.Exit(1)
	}

	defer conn.Close()

	// Create new SFTP client
	sc, err := sftp.NewClient(conn)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Unable to start SFTP subsystem: %v\n", err)
		os.Exit(1)
	}
	defer sc.Close()

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	listenAndListFiles(ctx, sc, "/upload")

	fmt.Println("End")
}

func listenAndListFiles(ctx context.Context, sc *sftp.Client, remoteDir string) {
	const (
		workerCount = 5
		tickPeriod  = 10 * time.Second
	)

	fileCh := make(chan os.FileInfo, 100)
	var wg sync.WaitGroup

	// Start worker pool
	for i := range workerCount {
		wg.Add(1)
		go worker(ctx, i, sc, fileCh, remoteDir, &wg)
	}

	ticker := time.NewTicker(tickPeriod)
	defer ticker.Stop()

loop:
	for {
		select {
		case <-ctx.Done():
			fmt.Println("Context cancelled, stopping listener...")
			break loop
		case <-ticker.C:
			files, err := sc.ReadDir(remoteDir)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Unable to list remote dir: %v\n", err)
				continue
			}

			for _, f := range files {
				if f.IsDir() {
					continue
				}

				select {
				case fileCh <- f:
				case <-ctx.Done():
					break loop
				}
			}

		}
	}

	close(fileCh)
	wg.Wait()
	fmt.Println("All workers stopped.")
}

func worker(ctx context.Context, id int, sc *sftp.Client, fileInfoCh <-chan os.FileInfo, remoteDir string, wg *sync.WaitGroup) {
	defer wg.Done()
	fmt.Printf("Worker %d started\n", id)

	for {
		select {
		case <-ctx.Done():
			fmt.Printf("Worker %d stopping...\n", id)
			return
		case fileInfo, ok := <-fileInfoCh:
			if !ok {
				fmt.Printf("Worker %d exiting (channel closed)\n", id)
				return
			}

			processFile(sc, remoteDir, fileInfo)
		}
	}
}

func processFile(sc *sftp.Client, remoteDir string, fileInfo os.FileInfo) {
	remoteFilePath := path.Join(remoteDir, fileInfo.Name())

	f, err := sc.Open(remoteFilePath)
	if err != nil {
		fmt.Printf("Error opening file %s: %v\n", fileInfo.Name(), err)
		return
	}
	defer f.Close()

	data := bytes.NewBuffer(nil)
	if _, err := f.WriteTo(data); err != nil {
		fmt.Printf("Error reading file %s: %v\n", fileInfo.Name(), err)
		return
	}

	fmt.Printf("Processing file %s (size: %d bytes)\n", fileInfo.Name(), len(data.Bytes()))

	if err := sc.Remove(remoteFilePath); err != nil {
		fmt.Printf("Error removing file %s: %v\n", fileInfo.Name(), err)
	}
}
