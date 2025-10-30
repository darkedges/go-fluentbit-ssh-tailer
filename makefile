all:
	go build -buildmode=c-shared -o in_ssh_tailer.so .

fast:
	go build in_ssh_tailer.go

clean:
	rm -rf *.so *.h *~