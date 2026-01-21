package main

import (
	"bytes"
	"fmt"
	"io"
	"log"
	"os"
)

func getLinesChannel(f io.ReadCloser) <-chan string {
	ch := make(chan string)

	go func() {
		readBuffer := make([]byte, 8)
		separator := []byte("\n")
		lineFragment := ""

		defer func() {
			if err := f.Close(); err != nil {
				log.Fatalf("Failed to close file: %v", err)
			}

			close(ch)
		}()

		for {
			bytesRead, err := f.Read(readBuffer)

			if bytesRead > 0 {
				dataChunk := readBuffer[:bytesRead]

				chunkParts := bytes.Split(dataChunk, separator)

				lineFragment += string(chunkParts[0][:])

				if len(chunkParts) == 2 {
					ch <- lineFragment
					lineFragment = string(chunkParts[1][:])
				}
			}

			if err == io.EOF {
				if lineFragment != "" {
					ch <- lineFragment
				}
				break
			}

			if err != nil {
				log.Fatalf("Error reading file: %v", err)
			}
		}
	}()

	return ch
}

func main() {
	filePath := "messages.txt"

	file, err := os.Open(filePath)
	if err != nil {
		log.Fatalf("Failed to open file: %v", err)
	}

	ch := getLinesChannel(file)

	for str := range ch {
		fmt.Printf("read: %s\n", str)
	}

}
